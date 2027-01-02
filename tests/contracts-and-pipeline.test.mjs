import assert from 'node:assert/strict';
import { holdTestSlot } from '../scripts/test-slot.mjs';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative, resolve } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { MANIFEST_INDEX_SCHEMA_VERSION, SEAM_V3_DOMAINS, verifyManifestIndex } from '../lib/seam-index.mjs';
import { V3_DOMAINS, V3_SOURCES, V3_SOURCE_TYPES } from '../solution-v3/resources/sources.mjs';

holdTestSlot();
const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const CONTRACTS_DIR = join(REPO_ROOT, 'contracts');
const PIPELINE_DIR = join(REPO_ROOT, 'research-pipeline');
const ARCHITECTURE_MD = join(REPO_ROOT, 'ARCHITECTURE.md');
const SHA256_RE = /^[a-f0-9]{64}$/;
const EXPECTED_PARITY_SPEC_SHA256 = '878bf3bf004f238676972a8a1cf7bde28ea2bb3ab38aebf59b57e08f047e048c';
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
  'oneOf', 'anyOf', 'allOf', 'not',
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
  for (const key of ['oneOf', 'anyOf', 'allOf']) {
    schema[key]?.forEach((s, i) => assertOnlySupportedKeywords(s, `${pointer}/${key}/${i}`));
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
  for (const sub of schema.allOf ?? []) errors.push(...validateSchema(rootSchema, value, sub, path));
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

test('contracts/ JSON schemas parse cleanly and align with Monday cold seam definitions', () => {
  const jsonFiles = walkFiles(CONTRACTS_DIR).filter(f => f.endsWith('.json'));
  assert.ok(jsonFiles.length >= 5, 'expected 4 JSON schemas plus parity spec in contracts/');
  for (const file of jsonFiles) {
    assert.doesNotThrow(() => JSON.parse(readFileSync(file, 'utf8')), `${relative(REPO_ROOT, file)} must parse as JSON`);
  }

  // 1. monday-foundry-seam/v1
  const seam = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-foundry-seam.v1.schema.json'), 'utf8'));
  assertOnlySupportedKeywords(seam);
  assert.equal(seam.$schema, 'https://json-schema.org/draft/2020-12/schema');
  assert.equal(seam.$defs.manifestIndex.properties.schemaVersion.const, 'monday-foundry-seam/v1');
  assert.equal(seam.$defs.manifestIndex.properties.mondayCommit.type, 'string');
  assert.equal(seam.$defs.manifestIndex.properties.mondayCommit.minLength, 1);
  assert.deepEqual(seam.$defs.domainName.enum, ['Research', 'Data', 'Strategy', 'Portfolio', 'Risk', 'Trading', 'Infrastructure']);
  const schemaRecordTypes = Object.keys(seam.$defs.domainManifest.properties.records.properties).sort();
  assert.ok(schemaRecordTypes.length > 0, 'domainManifest records must define at least one record type');
  for (const type of schemaRecordTypes) {
    assert.deepEqual(seam.$defs.domainManifest.properties.records.properties[type], { $ref: '#/$defs/recordList' }, type);
  }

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
  assert.ok(Object.hasOwn(bundle.properties, 'evm_clmm_pools'), 'monday.runtime_bundle.v1 must define optional evm_clmm_pools');
  assert.ok(!bundle.required.includes('evm_clmm_pools'), 'monday.runtime_bundle.v1 evm_clmm_pools must remain optional');
  const clmmPoolDef = bundle.$defs.evmClmmPoolConfig;
  assert.equal(clmmPoolDef.additionalProperties, false);
  assert.equal(clmmPoolDef.properties.hooks.const, '0x0000000000000000000000000000000000000000');
  assert.equal(clmmPoolDef.oneOf.length, 2);
  for (const key of Object.keys(clmmPoolDef.properties)) {
    assert.match(key, /^[a-z][a-z0-9_]*$/, `evmClmmPoolConfig property "${key}" must be snake_case`);
  }
  for (const key of Object.keys(bundle.properties)) {
    assert.match(key, /^[a-z][a-z0-9_]*$/, `monday.runtime_bundle.v1 property "${key}" must be snake_case`);
  }
  const artifactVariants = bundle.$defs.runtimeArtifact.oneOf.map(v => v.required[0]);
  assert.deepEqual(artifactVariants, ['ProbabilityReversal', 'Formula', 'Onnx', 'CexFourStage', 'FrozenModel', 'GbdtWick', 'XsPolicy']);
  assert.equal(bundle.$defs.runtimeXsPolicyStrategy.oneOf.length, 2);
  assert.equal(bundle.$defs.frozenXsAllocatorPolicyV1.properties.schema_version.const, 'monday.xs_allocator_policy.v1');
  assert.equal(Object.keys(bundle.$defs.runtimeGbdtWickStrategy.properties).length, 33);
  assert.ok(Object.hasOwn(bundle.$defs.runtimeGbdtWickStrategy.properties, 'micro_toxicity_guard'));
  assert.ok(!bundle.$defs.runtimeGbdtWickStrategy.required.includes('micro_toxicity_guard'));
  assert.deepEqual(bundle.$defs.runtimeMicroToxicityGuard.properties.mode.enum, ['Shadow', 'ActiveBidGuard']);
  assert.equal(bundle.$defs.microTransformer30s2mV1.properties.schema_version.const, 'monday.micro_transformer_30s2m.v1');
  assert.deepEqual(bundle.$defs.runtimeGbdtWickStrategy.properties.venue.enum, ['bybit', 'binance']);
  assert.deepEqual(bundle.$defs.runtimeGbdtWickStrategy.properties.market.enum, ['linear', 'usdm']);
  assert.equal(bundle.$defs.runtimeGbdtWickStrategy.oneOf.length, 2);

  const envelope = bundle.$defs.signed_deployment_envelope;
  assert.equal(envelope.additionalProperties, false);
  assert.deepEqual(envelope.required, ['envelope', 'key_id', 'signature_hex']);
  assert.equal(Object.keys(bundle.$defs.deployment_envelope.properties).length, 22);

  const attestation = bundle.$defs.runtime_bundle_attestation;
  assert.equal(attestation.additionalProperties, false);
  assert.deepEqual(attestation.required, ['schema_version', 'bundle_id', 'bundle_hash', 'key_id', 'signature_hex']);

  // 4. monday-cold-execution-telemetry/v1 (executionQualityRollup + accountLedgerProjection)
  const telemetry = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-cold-execution-telemetry.v1.schema.json'), 'utf8'));
  assertOnlySupportedKeywords(telemetry);
  assert.equal(telemetry.$schema, 'https://json-schema.org/draft/2020-12/schema');
  assert.deepEqual(
    telemetry.oneOf.map(branch => branch.$ref),
    ['#/$defs/executionQualityRollup', '#/$defs/accountLedgerProjection'],
  );
  assert.equal(telemetry.$defs.sha256.pattern, '^[a-f0-9]{64}$');

  const rollup = telemetry.$defs.executionQualityRollup;
  assert.equal(rollup.additionalProperties, false);
  assert.equal(rollup.properties.schema_version.const, 'monday.execution_quality_rollup.v1');
  const expectedRollupRequired = [
    'schema_version',
    'generated_at',
    'strategy_version_id',
    'account_id',
    'venue_id',
    'environment',
    'window_from',
    'window_to',
    'trade_count',
    'tp_hits',
    'sl_hits',
    'ttl_exits',
    'selectivity_counters',
    'realized_half_spread_p50_bps',
    'realized_half_spread_p90_bps',
    'mean_net_bps',
    'max_drawdown_pct',
    'payload_digest',
  ];
  for (const field of expectedRollupRequired) {
    assert.ok(rollup.required.includes(field), `executionQualityRollup must require ${field}`);
    assert.ok(Object.hasOwn(rollup.properties, field), `executionQualityRollup must define ${field}`);
  }
  const expectedRollupOptional = [
    'feed_validity_transitions',
    'oms_reject_escalation',
    'fill_markouts_bps',
    'onchain_state_checks',
    'fill_selectivity_gap_bps',
    'evaluated_armed_signals',
    'missed_deep_wicks_count',
    'top_symbol',
    'top_symbol_share_pct',
    'questdb_table_ref',
    'portfolio_snapshot_id',
    'execution_receipt_ids',
    'notes',
  ];
  for (const optField of expectedRollupOptional) {
    assert.ok(Object.hasOwn(rollup.properties, optField), `executionQualityRollup must define optional ${optField}`);
    assert.ok(!rollup.required.includes(optField), `executionQualityRollup optional ${optField} must not be required`);
  }
  const selectivity = telemetry.$defs.selectivityCounters;
  assert.equal(selectivity.additionalProperties, false);
  assert.deepEqual(selectivity.required, [
    'post_only_reject_count',
    'cancel_race_fill_count',
    'partial_fill_count',
    'burst_latency_applied_count',
    'missed_touch_queue_count',
  ]);

  const projection = telemetry.$defs.accountLedgerProjection;
  assert.equal(projection.additionalProperties, false);
  assert.equal(projection.properties.schema_version.const, 'monday.account_ledger_projection.v1');
  assert.equal(projection.properties.hot_path_foundry_calls_forbidden.const, true);
  const expectedProjectionRequired = [
    'schema_version',
    'projected_at',
    'hot_path_foundry_calls_forbidden',
    'ledger_sequence',
    'strategy_version_id',
    'account_id',
    'venue_id',
    'portfolio_id',
    'account_mode',
    'positions',
    'open_orders',
    'reconciliation',
    'monday_v2_refs',
    'payload_digest',
  ];
  for (const field of expectedProjectionRequired) {
    assert.ok(projection.required.includes(field), `accountLedgerProjection must require ${field}`);
    assert.ok(Object.hasOwn(projection.properties, field), `accountLedgerProjection must define ${field}`);
  }
  for (const defName of [
    'executionQualityRollup',
    'selectivityCounters',
    'feedValidityTransitions',
    'omsRejectEscalation',
    'fillMarkoutsBps',
    'onchainStateCheck',
    'accountLedgerProjection',
    'ledgerPosition',
    'ledgerOpenOrder',
    'ledgerReconciliation',
    'mondayV2Refs',
  ]) {
    const def = telemetry.$defs[defName];
    assert.equal(def.additionalProperties, false, `${defName} must disallow additionalProperties`);
    for (const key of Object.keys(def.properties)) {
      assert.match(key, /^[a-z][a-z0-9_]*$/, `${defName} property "${key}" must be snake_case`);
    }
  }
});

test('Contract 1 verifies V3 domain files, byte digests, source ownership and completeness', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'mfs-seam-v3-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, 'manifest-index.json');
  const verify = () => verifyManifestIndex(dir, { requireIndex: true });
  assert.equal(verifyManifestIndex(dir).verified, false);
  assert.throws(verify, /required .*not found/);
  const domains = {};
  const index = { schemaVersion: 'monday-foundry-seam/v3', generatedAt: '2026-12-20T12:00:00Z', domains };
  const writeIndex = (overrides = {}) => writeFileSync(path, JSON.stringify({ ...index, ...overrides }));
  function writeDomain(domain, records, errors = []) {
    const file = domain.toLowerCase() + '.json';
    const manifest = { scope: 'test:v3', complete: !errors.length, records, ...(errors.length ? { errors } : {}) };
    writeFileSync(join(dir, file), JSON.stringify(manifest) + '\n');
    domains[domain] = { file, sha256: sha256File(join(dir, file)), recordCount: Object.values(records).flat().length, complete: manifest.complete };
  }
  for (const domain of V3_DOMAINS) {
    const types = V3_SOURCE_TYPES.filter(type => V3_SOURCES[type].domain === domain);
    writeDomain(domain, Object.fromEntries(types.map(type => [type, []])));
  }
  writeDomain('Trading', { Portfolio: [{ portfolioId: 'src:pf:1', title: 'Paper', kind: 'paper', status: 'active', baseAsset: 'USD' }] });
  writeDomain('Operations', {}, ['incomplete read']);
  writeIndex();
  const result = verify();
  assert.equal(result.verified, true);
  assert.equal(result.schemaVersion, MANIFEST_INDEX_SCHEMA_VERSION);
  assert.deepEqual(Object.keys(result.entries).sort(), [...V3_DOMAINS].sort());
  assert.equal(result.entries.Trading.recordCount, 1);
  assert.equal(result.entries.Operations.complete, false);

  const schema = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-foundry-seam.v3.schema.json'), 'utf8'));
  assertOnlySupportedKeywords(schema);
  assert.equal(MANIFEST_INDEX_SCHEMA_VERSION, 'monday-foundry-seam/v3');
  assert.deepEqual(schema.$defs.domainName.enum, SEAM_V3_DOMAINS);
  assert.deepEqual([...SEAM_V3_DOMAINS].sort(), [...V3_DOMAINS].sort());
  assert.deepEqual(Object.keys(schema.$defs.domainManifest.properties.records.properties).sort(), [...V3_SOURCE_TYPES].sort());
  assert.equal(V3_SOURCE_TYPES.length, 24);
  assertValidAgainstSchema(schema, index, 'V3 index');
  for (const entry of Object.values(result.entries)) {
    assertValidAgainstSchema(schema, JSON.parse(readFileSync(entry.path, 'utf8')), entry.file);
  }
  const { Market, ...others } = domains;
  const list = Object.entries(domains).map(([domain, entry]) => ({ domain, ...entry })).reverse();
  assertValidAgainstSchema(schema, { ...index, domains: list }, 'seven domains in any order');
  writeIndex({ domains: list, generatedAt: '2026-12-20T20:00:00.123456789+08:00' });
  assert.equal(verify().verified, true);
  for (const missing of V3_DOMAINS) {
    const duplicate = list.filter(entry => entry.domain !== missing);
    duplicate.push({ ...duplicate[0], file: 'other.json' });
    assertInvalidAgainstSchema(schema, { ...index, domains: duplicate }, 'duplicate domain with distinct filename');
    writeIndex({ domains: duplicate });
    assert.throws(verify, /duplicate/);
  }
  for (const generatedAt of [undefined, null, 0, '2025-02-29T00:00:00Z', '2026-12-20', '2026-12-20T12:00:00', '2026-12-20T12:00:00+25:00']) {
    writeIndex({ generatedAt });
    assert.throws(verify, /generatedAt/);
  }
  const rawIndex = JSON.stringify(index);
  for (const duplicate of [
    rawIndex.replace('"schemaVersion":', '"schemaVersion":null,"schemaVersion":'),
    rawIndex.replace('"Market":', '"\\u004darket":{},"Market":'),
    rawIndex.replace('"file":', '"file":"wrong.json","file":'),
  ]) {
    writeFileSync(path, duplicate);
    assert.throws(verify, /duplicate JSON/i);
  }
  writeIndex({ domains: others });
  assert.throws(verify, /missing required Domain "Market"/);
  assert.equal(verifyManifestIndex(dir, { requireIndex: true, domains: ['Trading'] }).verified, true);
  for (const unknown of ['Data', 'Portfolio', 'Infrastructure', 'Unregistered']) {
    const invalid = { ...index, domains: { ...others, [unknown]: Market } };
    assertInvalidAgainstSchema(schema, invalid, unknown);
    writeIndex(invalid);
    assert.throws(verify, /unknown Business Domain/);
  }
  writeIndex({ domains: [{ domain: 'Market', ...Market }, { domain: 'Market', ...Market }] });
  assert.throws(verify, /duplicate/);
  for (const [patch, error] of [
    [{ sha256: 'A'.repeat(64) }, /64-hex/],
    [{ sha256: 'a'.repeat(63) }, /64-hex/],
    [{ recordCount: 12 }, /recordCount mismatch/],
    [{ complete: false }, /complete flag mismatch/],
    [{ file: '../market.json' }, /filename/],
  ]) {
    writeIndex({ domains: { ...domains, Market: { ...Market, ...patch } } });
    assert.throws(verify, error);
  }
  writeIndex();
  const marketPath = join(dir, Market.file);
  writeFileSync(marketPath, ' ', { flag: 'a' });
  assert.throws(verify, /SHA-256 digest mismatch/);
  const writeRawMarket = (raw, recordCount) => {
    writeFileSync(marketPath, raw);
    domains.Market = { ...Market, recordCount, sha256: sha256File(marketPath) };
    writeIndex();
  };
  for (const scope of [undefined, null, false, '', ' ']) {
    writeRawMarket(JSON.stringify({ scope, complete: true, records: {} }), 0);
    assert.throws(verify, /scope/);
  }
  for (const row of [null, false, 0, 'record', []]) {
    writeRawMarket(JSON.stringify({ scope: 'test:v3', complete: true, records: { Market: [row] } }), 1);
    assert.throws(verify, /record.*object/i);
  }
  writeRawMarket('{"scope":"test","complete":true,"records":{"Market":[{"id":0,"\\u0069d":1}]}}', 1);
  assert.throws(verify, /duplicate JSON/i);
  writeRawMarket('{"scope":"test","complete":true,"records":{"Market":[{}],"Market":[]}}', 0);
  assert.throws(verify, /duplicate JSON/i);
  writeDomain('Market', { Market: [{ title: '{"title": "quoted"}' }, { title: '}' }] });
  writeIndex();
  assert.equal(verify().entries.Market.recordCount, 2);
  writeFileSync(marketPath, JSON.stringify({ scope: 'test:v3', complete: 'false', records: {} }));
  domains.Market.sha256 = sha256File(marketPath);
  writeIndex();
  assert.throws(verify, /completeness metadata/);
  for (const type of ['Dataset', 'Portfolio']) {
    writeDomain('Market', { [type]: [] });
    writeIndex();
    assert.throws(verify, /source type/);
  }
  rmSync(marketPath);
  symlinkSync('trading.json', marketPath);
  assert.throws(verify, /symbolic link/);
  rmSync(path);
  symlinkSync('trading.json', path);
  assert.throws(verify, /symbolic link/);
});

test('Contract 3 separates the V3 wire digests and describes the Rust mandate receipt on disk', () => {
  const schema = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-execution-receipt.v3.schema.json'), 'utf8'));
  assertOnlySupportedKeywords(schema);
  const payloadDigest = 'a'.repeat(64);
  const evidenceDigest = 'b'.repeat(64);
  const input = {
    receiptId: 'rcpt:v3:1', title: 'Paper activation', mandateRef: 'gov:m:paper',
    operationId: 'monday-executor:ActivateMandate', externalId: 'paper-1', providerRef: 'paper',
    computeEndpointResourceId: 'endpoint:paper', status: 'activated', sequence: 1,
    observedAt: '2026-12-20T12:00:00Z', verifiedSource: 'monday-executor', payloadDigest,
  };
  assertValidAgainstSchema(schema, input, 'wire input with config only');
  assertValidAgainstSchema(schema, { ...input, evidenceDigest }, 'wire input with both digests');
  const { payloadDigest: omitted, ...withoutConfig } = input;
  assertInvalidAgainstSchema(schema, { ...withoutConfig, evidenceDigest }, 'evidence cannot replace config');
  for (const bad of [null, '', 'A'.repeat(64), 'f'.repeat(63), 'g'.repeat(64), [payloadDigest]]) {
    assertInvalidAgainstSchema(schema, { ...input, evidenceDigest: bad }, 'malformed host digest');
    assertInvalidAgainstSchema(schema, { ...input, payloadDigest: bad }, 'malformed config digest');
  }
  const persisted = {
    schemaVersion: 'monday-v3-mandate-receipt/v1', mandateId: input.mandateRef, revision: '1',
    receiptId: input.receiptId, confirmationAction: 'RecordMandateActivated', receiptInput: input,
    evidenceDigest, evidence: {
      mandateId: input.mandateRef, revision: '1', kind: 'Activating', environment: 'paper',
      configDigest: payloadDigest, targetDigest: 'c'.repeat(64), providerRef: input.providerRef,
      computeEndpointResourceId: input.computeEndpointResourceId, verifiedSource: input.verifiedSource,
      observedAt: input.observedAt, bundlePath: 'paper.json', commandExitCode: 0,
      commandStdout: '', commandStderr: '', readbackExitCode: 0, readbackStdout: '{}', readbackStderr: '',
    },
  };
  assertValidAgainstSchema(schema, persisted, 'Rust mandate receipt');
  assertInvalidAgainstSchema(schema, { ...persisted, evidenceDigest: null }, 'disk receipt needs evidence');
});

test('contracts README pins the SHA-256 of each V3 schema', () => {
  const readme = readFileSync(join(CONTRACTS_DIR, 'README.md'), 'utf8');
  for (const name of ['monday-foundry-seam.v3.schema.json', 'monday-execution-receipt.v3.schema.json']) {
    const digest = sha256File(join(CONTRACTS_DIR, name));
    assert.ok(readme.split('\n').some(line => line.includes(name) && line.includes(digest)), name);
  }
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

  // 1. GbdtWick (PR #1487 Bybit Linear & PR #1495 Binance USD-M) with state_path present and omitted/null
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
  assertValidAgainstSchema(bundleSchema, baseBundle({ GbdtWick: { strategy: gbdtStrategy } }), 'RuntimeBundle GbdtWick Bybit Linear with state_path');
  const { state_path: _omit, ...gbdtNoState } = gbdtStrategy;
  assertValidAgainstSchema(bundleSchema, baseBundle({ GbdtWick: { strategy: gbdtNoState } }), 'RuntimeBundle GbdtWick Bybit Linear without state_path');
  assertValidAgainstSchema(bundleSchema, baseBundle({ GbdtWick: { strategy: { ...gbdtNoState, state_path: null } } }), 'RuntimeBundle GbdtWick Bybit Linear with null state_path');

  const binanceGbdtStrategy = {
    ...gbdtStrategy,
    mission_id: 'strategy-b-v2-binance-usdm-202612',
    precommit_id: 'binance-gbdt-wick-precommit:strategy-b-v2-binance-usdm-202612',
    venue: 'binance',
    market: 'usdm',
    taker_fee_bps: 5.0,
  };
  assertValidAgainstSchema(bundleSchema, baseBundle({ GbdtWick: { strategy: binanceGbdtStrategy } }), 'RuntimeBundle GbdtWick Binance USD-M with state_path');
  const { state_path: _omitBinance, ...binanceGbdtNoState } = binanceGbdtStrategy;
  assertValidAgainstSchema(bundleSchema, baseBundle({ GbdtWick: { strategy: binanceGbdtNoState } }), 'RuntimeBundle GbdtWick Binance USD-M without state_path');
  assertValidAgainstSchema(bundleSchema, baseBundle({ GbdtWick: { strategy: { ...binanceGbdtNoState, state_path: null } } }), 'RuntimeBundle GbdtWick Binance USD-M with null state_path');

  const makeMicroLayer = () => ({
    self_attn_in_proj_weight: new Array(12288).fill(0),
    self_attn_in_proj_bias: new Array(192).fill(0),
    self_attn_out_proj_weight: new Array(4096).fill(0),
    self_attn_out_proj_bias: new Array(64).fill(0),
    linear1_weight: new Array(8192).fill(0),
    linear1_bias: new Array(128).fill(0),
    linear2_weight: new Array(8192).fill(0),
    linear2_bias: new Array(64).fill(0),
    norm1_weight: new Array(64).fill(1),
    norm1_bias: new Array(64).fill(0),
    norm2_weight: new Array(64).fill(1),
    norm2_bias: new Array(64).fill(0),
  });
  const microToxicityGuard = {
    mode: 'Shadow',
    bid_pull_threshold_bps: 3.0,
    ask_pull_threshold_bps: 3.0,
    min_eval_interval_ms: 250,
    require_full_warmup: true,
    model: {
      schema_version: 'monday.micro_transformer_30s2m.v1',
      model_id: 'r29_micro_transformer_30s2m_v1',
      model_sha256: hex64('9'),
      dataset_snapshot_digest: hex64('8'),
      symbols: strategyB36Symbols,
      norm_mu: new Array(18).fill(0),
      norm_sd: new Array(18).fill(1),
      seeds: [
        {
          seed: 42,
          pos_emb: new Array(768).fill(0),
          patch_proj_weight: new Array(5760).fill(0),
          patch_proj_bias: new Array(64).fill(0),
          patch_ln_weight: new Array(64).fill(1),
          patch_ln_bias: new Array(64).fill(0),
          layers: [makeMicroLayer(), makeMicroLayer()],
          attn_pool_weight: new Array(64).fill(0),
          attn_pool_bias: 0,
          head_0_weight: new Array(8192).fill(0),
          head_0_bias: new Array(64).fill(0),
          head_ln_weight: new Array(64).fill(1),
          head_ln_bias: new Array(64).fill(0),
          head_out_weight: new Array(192).fill(0),
          head_out_bias: new Array(3).fill(0),
        },
      ],
    },
  };
  assertValidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, micro_toxicity_guard: null } } }),
    'RuntimeBundle GbdtWick with null micro_toxicity_guard',
  );
  assertValidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, micro_toxicity_guard: microToxicityGuard } } }),
    'RuntimeBundle GbdtWick with Shadow micro_toxicity_guard',
  );
  assertValidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, micro_toxicity_guard: { ...microToxicityGuard, mode: 'ActiveBidGuard' } } } }),
    'RuntimeBundle GbdtWick with ActiveBidGuard micro_toxicity_guard',
  );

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

  // 7. Optional Stage 3 P2-4 evm_clmm_pools[] (public-EVM Uniswap v3/v4 read-only projection)
  const univ3UsdcWethPool = {
    chain_id: 1,
    protocol: 'univ3',
    factory_or_pool_manager: '0x1F98431c8aD98523631AE4a59f267346ea31F984',
    pool_id_or_address: '0x88e6A0c2dDD26FEEb64F039a2c41296FcB3f5640',
    token0: '0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48',
    token1: '0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2',
    token0_decimals: 6,
    token1_decimals: 18,
    fee_pips: 500,
    tick_spacing: 10,
    hooks: '0x0000000000000000000000000000000000000000',
    invert_pair: true,
    depth_ticks: 200,
    code_hash: `0x${hex64('c')}`,
  };
  const univ4BaseEthUsdcPool = {
    chain_id: 8453,
    protocol: 'univ4',
    factory_or_pool_manager: '0x498581ff718922c3f8e6a244956af099b2652b2b',
    pool_id_or_address: `0x${hex64('d')}`,
    token0: '0x0000000000000000000000000000000000000000',
    token1: '0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913',
    token0_decimals: 18,
    token1_decimals: 6,
    fee_pips: 500,
    tick_spacing: 10,
    hooks: '0x0000000000000000000000000000000000000000',
    invert_pair: false,
    depth_ticks: 500,
  };
  assertValidAgainstSchema(
    bundleSchema,
    { ...baseBundle({ GbdtWick: { strategy: gbdtStrategy } }), evm_clmm_pools: [] },
    'RuntimeBundle with empty evm_clmm_pools array',
  );
  assertValidAgainstSchema(
    bundleSchema,
    { ...baseBundle({ GbdtWick: { strategy: gbdtStrategy } }), evm_clmm_pools: [univ3UsdcWethPool, univ4BaseEthUsdcPool] },
    'RuntimeBundle with public-EVM Uni v3 (invert_pair=true, code_hash) + Uni v4 (bytes32 PoolId, omitted code_hash)',
  );
  assertValidAgainstSchema(
    bundleSchema,
    { ...baseBundle({ GbdtWick: { strategy: gbdtStrategy } }), evm_clmm_pools: [{ ...univ4BaseEthUsdcPool, code_hash: null }] },
    'RuntimeBundle with evm_clmm_pools explicit null code_hash',
  );
  assertValidAgainstSchema(
    bundleSchema,
    { ...baseBundle({ GbdtWick: { strategy: gbdtStrategy } }), evm_clmm_pools: [{ ...univ3UsdcWethPool, token0_decimals: 0, token1_decimals: 36, fee_pips: 999999, depth_ticks: 2000 }] },
    'RuntimeBundle with evm_clmm_pools boundary bounds (decimals 0..36, fee_pips 999999, depth_ticks 2000)',
  );

  // Negative tests
  const { schema_version: _missingSchema, ...noSchemaVersion } = formulaBundle;
  assertInvalidAgainstSchema(bundleSchema, noSchemaVersion, 'RuntimeBundle missing schema_version');
  assertInvalidAgainstSchema(bundleSchema, { ...formulaBundle, extra_field: 1 }, 'RuntimeBundle unknown top-level field');
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: null },
    'RuntimeBundle null evm_clmm_pools must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: univ3UsdcWethPool },
    'RuntimeBundle non-array evm_clmm_pools must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ3UsdcWethPool, pool_id_or_address: `0x${hex64('d')}` }] },
    'evm_clmm_pools univ3 with 32-byte PoolId must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ4BaseEthUsdcPool, pool_id_or_address: '0x88e6A0c2dDD26FEEb64F039a2c41296FcB3f5640' }] },
    'evm_clmm_pools univ4 with 20-byte pool address must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ4BaseEthUsdcPool, hooks: '0x0000000000000000000000000000000000000001' }] },
    'evm_clmm_pools non-zero Uni v4 hooks must be rejected fail-closed',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ3UsdcWethPool, protocol: 'univ2' }] },
    'evm_clmm_pools unsupported protocol must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ3UsdcWethPool, chain_id: 0 }] },
    'evm_clmm_pools chain_id=0 must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ3UsdcWethPool, token0_decimals: 37 }] },
    'evm_clmm_pools token0_decimals > 36 (i128 safety bound) must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ3UsdcWethPool, fee_pips: 0 }] },
    'evm_clmm_pools fee_pips=0 must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ4BaseEthUsdcPool, fee_pips: 8388608 }] },
    'evm_clmm_pools dynamic fee flag (0x800000) must be rejected fail-closed',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ3UsdcWethPool, tick_spacing: 0 }] },
    'evm_clmm_pools tick_spacing=0 must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ3UsdcWethPool, depth_ticks: 0 }] },
    'evm_clmm_pools depth_ticks=0 must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ3UsdcWethPool, depth_ticks: 2001 }] },
    'evm_clmm_pools depth_ticks > 2000 must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ3UsdcWethPool, code_hash: '0x1234' }] },
    'evm_clmm_pools malformed code_hash must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [{ ...univ3UsdcWethPool, private_key_ref: 'forbidden' }] },
    'evm_clmm_pools extra property must be rejected',
  );
  const { invert_pair: _omitInvert, ...poolMissingInvert } = univ3UsdcWethPool;
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...formulaBundle, evm_clmm_pools: [poolMissingInvert] },
    'evm_clmm_pools missing required invert_pair must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ kind: 'gbdt', sha256: hex64('9') }),
    'RuntimeBundle legacy flat artifactDescriptor must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, venue: 'okx' } } }),
    'GbdtWick unsupported venue must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, venue: 'binance' } } }),
    'GbdtWick mismatched (binance, linear) with bybit precommit_id must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...binanceGbdtStrategy, market: 'linear' } } }),
    'GbdtWick mismatched (binance, linear) with binance precommit_id must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, market: 'usdm' } } }),
    'GbdtWick mismatched (bybit, usdm) with bybit precommit_id must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...binanceGbdtStrategy, venue: 'bybit' } } }),
    'GbdtWick mismatched (bybit, usdm) with binance precommit_id must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...binanceGbdtStrategy, precommit_id: 'bybit-gbdt-wick-precommit:strategy-b-v2-binance-usdm-202612' } } }),
    'GbdtWick mismatched (binance, usdm) with bybit precommit_id must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, precommit_id: 'binance-gbdt-wick-precommit:strategy-b-v2-soak-202612' } } }),
    'GbdtWick mismatched (bybit, linear) with binance precommit_id must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, market: 'spot' } } }),
    'GbdtWick unsupported market (bybit, spot) must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...binanceGbdtStrategy, market: 'spot' } } }),
    'GbdtWick unsupported market (binance, spot) must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, precommit_id: 'bybit-gbdt-wick-precommit:' } } }),
    'GbdtWick empty bybit precommit_id suffix must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...binanceGbdtStrategy, precommit_id: 'binance-gbdt-wick-precommit:' } } }),
    'GbdtWick empty binance precommit_id suffix must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...binanceGbdtStrategy, unknown_extra_field: 1 } } }),
    'GbdtWick Binance USD-M unknown extra property must be rejected',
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
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, micro_toxicity_guard: { ...microToxicityGuard, mode: 'LiveOverride' } } } }),
    'GbdtWick invalid micro_toxicity_guard.mode must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, micro_toxicity_guard: { ...microToxicityGuard, bid_pull_threshold_bps: 0 } } } }),
    'GbdtWick non-positive micro_toxicity_guard.bid_pull_threshold_bps must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, micro_toxicity_guard: { ...microToxicityGuard, min_eval_interval_ms: 10 } } } }),
    'GbdtWick micro_toxicity_guard.min_eval_interval_ms below 50ms must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, micro_toxicity_guard: { ...microToxicityGuard, extra_field: true } } } }),
    'GbdtWick micro_toxicity_guard unknown field must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({
      GbdtWick: {
        strategy: {
          ...gbdtStrategy,
          micro_toxicity_guard: {
            ...microToxicityGuard,
            model: { ...microToxicityGuard.model, norm_sd: new Array(18).fill(0) },
          },
        },
      },
    }),
    'GbdtWick micro_toxicity_guard.model non-positive norm_sd must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({
      GbdtWick: {
        strategy: {
          ...gbdtStrategy,
          micro_toxicity_guard: {
            ...microToxicityGuard,
            model: {
              ...microToxicityGuard.model,
              seeds: [{ ...microToxicityGuard.model.seeds[0], layers: [makeMicroLayer()] }],
            },
          },
        },
      },
    }),
    'GbdtWick micro_toxicity_guard.model wrong layer count must be rejected',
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

test('contracts/monday-cold-execution-telemetry.v1.schema.json validates monday.execution_quality_rollup.v1 positive and negative payloads', () => {
  const telemetrySchema = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-cold-execution-telemetry.v1.schema.json'), 'utf8'));
  const digest = 'a'.repeat(64);

  const minimalRollup = {
    schema_version: 'monday.execution_quality_rollup.v1',
    generated_at: '2026-12-09T04:00:00Z',
    strategy_version_id: 'sv:strategy-b-gbdt-v2',
    account_id: 'acct:paper-bybit-tokyo-v2',
    venue_id: 'venue:bybit-usdt-perps',
    environment: 'paper',
    window_from: '2026-12-08T04:00:00Z',
    window_to: '2026-12-09T04:00:00Z',
    trade_count: 18,
    tp_hits: 12,
    sl_hits: 2,
    ttl_exits: 4,
    selectivity_counters: {
      post_only_reject_count: 5,
      cancel_race_fill_count: 1,
      partial_fill_count: 3,
      burst_latency_applied_count: 2,
      missed_touch_queue_count: 7,
    },
    realized_half_spread_p50_bps: 1.8,
    realized_half_spread_p90_bps: 4.2,
    mean_net_bps: -2.35,
    max_drawdown_pct: 1.45,
    payload_digest: digest,
  };
  assertValidAgainstSchema(telemetrySchema, minimalRollup, 'minimal executionQualityRollup');

  const fullRollup = {
    ...minimalRollup,
    venue_id: 'venue:binance-usdm-perps',
    environment: 'live_small',
    feed_validity_transitions: {
      stale_count: 2,
      crossed_count: 1,
      gapped_count: 3,
      cancel_all_triggers: 4,
    },
    oms_reject_escalation: {
      cancel_rejected_count: 1,
      pending_fill_transitions: 1,
      expected_reject_cooldowns: 2,
      fatal_reject_halts: 0,
    },
    fill_markouts_bps: {
      h0s: '4.25',
      h1s: '3.10',
      h2s: '1.85',
      h4s: '-0.50',
      h8s: '-1.20',
      h16s: '2.05',
      sample_count: 18,
    },
    onchain_state_checks: [
      {
        chain_id: 1,
        venue: 'univ3:ethereum',
        reorg_resync_count: 0,
        window_drift_count: 0,
        bloom_retry_timeouts: 1,
        last_verified_block: 21500123,
      },
      {
        chain_id: 8453,
        venue: 'univ4:base',
        reorg_resync_count: 1,
        window_drift_count: 0,
        bloom_retry_timeouts: 0,
        last_verified_block: 24100888,
      },
      {
        chain_id: 137,
        venue: 'polymarket:polygon',
        reorg_resync_count: 2,
        window_drift_count: 0,
        bloom_retry_timeouts: 0,
        last_verified_block: 65200444,
      },
    ],
    mean_net_bps: 14.8,
    fill_selectivity_gap_bps: -3.2,
    evaluated_armed_signals: 142,
    missed_deep_wicks_count: 9,
    top_symbol: 'SOLUSDT',
    top_symbol_share_pct: 22.2,
    questdb_table_ref: 'questdb:monday_exec_telemetry.exec_fills_us_v1',
    portfolio_snapshot_id: 'snap:paper-b-v2-20261209T0400',
    execution_receipt_ids: ['rcpt:exec:dep-001:rev-3:activate'],
    notes: '24h cold rollup synced to QuestDB and MondayV2 Ontology SQL.',
  };
  assertValidAgainstSchema(telemetrySchema, fullRollup, 'full executionQualityRollup with optional fields');

  assertValidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      feed_validity_transitions: {
        stale_count: 0,
        crossed_count: 0,
        gapped_count: 0,
        cancel_all_triggers: 0,
      },
    },
    'executionQualityRollup with zeroed feed_validity_transitions',
  );

  assertValidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      trade_count: 0,
      tp_hits: 0,
      sl_hits: 0,
      ttl_exits: 0,
      fill_selectivity_gap_bps: null,
      top_symbol: null,
      top_symbol_share_pct: null,
    },
    'executionQualityRollup with zero trades and explicit null optional fields',
  );

  for (const environment of ['paper', 'shadow', 'live_small', 'live']) {
    assertValidAgainstSchema(
      telemetrySchema,
      { ...minimalRollup, environment },
      `executionQualityRollup environment=${environment}`,
    );
  }

  // Negative cases
  const { selectivity_counters: _omitCounters, ...noSelectivity } = minimalRollup;
  assertInvalidAgainstSchema(telemetrySchema, noSelectivity, 'executionQualityRollup missing selectivity_counters');

  const { missed_touch_queue_count: _omitQueue, ...partialCounters } = minimalRollup.selectivity_counters;
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, selectivity_counters: partialCounters },
    'executionQualityRollup missing selectivity counter key',
  );

  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, selectivity_counters: { ...minimalRollup.selectivity_counters, post_only_reject_count: -1 } },
    'executionQualityRollup negative selectivity counter',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, selectivity_counters: { ...minimalRollup.selectivity_counters, partial_fill_count: 1.5 } },
    'executionQualityRollup non-integer selectivity counter',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, selectivity_counters: { ...minimalRollup.selectivity_counters, extra_counter: 0 } },
    'executionQualityRollup extra selectivity counter key',
  );

  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      feed_validity_transitions: { stale_count: 0, crossed_count: 0, gapped_count: 0 },
    },
    'executionQualityRollup feed_validity_transitions missing cancel_all_triggers',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      feed_validity_transitions: { stale_count: -1, crossed_count: 0, gapped_count: 0, cancel_all_triggers: 0 },
    },
    'executionQualityRollup negative feed_validity_transitions stale_count',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      feed_validity_transitions: { stale_count: 0, crossed_count: 1.5, gapped_count: 0, cancel_all_triggers: 0 },
    },
    'executionQualityRollup non-integer feed_validity_transitions crossed_count',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      feed_validity_transitions: {
        stale_count: 0,
        crossed_count: 0,
        gapped_count: 0,
        cancel_all_triggers: 0,
        not_seeded_count: 1,
      },
    },
    'executionQualityRollup extra key inside feed_validity_transitions',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, feed_validity_transitions: null },
    'executionQualityRollup null feed_validity_transitions',
  );

  assertValidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      oms_reject_escalation: {
        cancel_rejected_count: 0,
        pending_fill_transitions: 0,
        expected_reject_cooldowns: 0,
        fatal_reject_halts: 0,
      },
    },
    'executionQualityRollup with zeroed oms_reject_escalation',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      oms_reject_escalation: {
        cancel_rejected_count: 0,
        pending_fill_transitions: 0,
        expected_reject_cooldowns: 0,
      },
    },
    'executionQualityRollup oms_reject_escalation missing fatal_reject_halts',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      oms_reject_escalation: {
        cancel_rejected_count: -1,
        pending_fill_transitions: 0,
        expected_reject_cooldowns: 0,
        fatal_reject_halts: 0,
      },
    },
    'executionQualityRollup negative oms_reject_escalation cancel_rejected_count',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      oms_reject_escalation: {
        cancel_rejected_count: 0,
        pending_fill_transitions: 1.5,
        expected_reject_cooldowns: 0,
        fatal_reject_halts: 0,
      },
    },
    'executionQualityRollup non-integer oms_reject_escalation pending_fill_transitions',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      oms_reject_escalation: {
        cancel_rejected_count: 0,
        pending_fill_transitions: 0,
        expected_reject_cooldowns: 0,
        fatal_reject_halts: 0,
        extra_oms_counter: 1,
      },
    },
    'executionQualityRollup extra key inside oms_reject_escalation',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, oms_reject_escalation: null },
    'executionQualityRollup null oms_reject_escalation',
  );

  // Stage 3 P2-1 fill_markouts_bps positive & negative tests
  assertValidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      fill_markouts_bps: {
        h0s: '0',
        h1s: '0',
        h2s: '0',
        h4s: '0',
        h8s: '0',
        h16s: '0',
        sample_count: 0,
      },
    },
    'executionQualityRollup with zeroed fill_markouts_bps',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      fill_markouts_bps: {
        h0s: '1.0',
        h1s: '1.0',
        h2s: '1.0',
        h4s: '1.0',
        h8s: '1.0',
        sample_count: 5,
      },
    },
    'executionQualityRollup fill_markouts_bps missing h16s',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      fill_markouts_bps: {
        h0s: 1.25,
        h1s: '1.0',
        h2s: '1.0',
        h4s: '1.0',
        h8s: '1.0',
        h16s: '1.0',
        sample_count: 5,
      },
    },
    'executionQualityRollup fill_markouts_bps JSON float must be rejected (exact decimal string required)',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      fill_markouts_bps: {
        h0s: 'NaN',
        h1s: '1.0',
        h2s: '1.0',
        h4s: '1.0',
        h8s: '1.0',
        h16s: '1.0',
        sample_count: 5,
      },
    },
    'executionQualityRollup fill_markouts_bps NaN string must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      fill_markouts_bps: {
        h0s: '0',
        h1s: '0',
        h2s: '0',
        h4s: '0',
        h8s: '0',
        h16s: '0',
        sample_count: -1,
      },
    },
    'executionQualityRollup fill_markouts_bps negative sample_count must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      fill_markouts_bps: {
        h0s: '0',
        h1s: '0',
        h2s: '0',
        h4s: '0',
        h8s: '0',
        h16s: '0',
        sample_count: 1,
        h32s: '0',
      },
    },
    'executionQualityRollup extra key inside fill_markouts_bps must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, fill_markouts_bps: null },
    'executionQualityRollup null fill_markouts_bps must be rejected',
  );

  // Stage 3 P2-2..P2-4 onchain_state_checks[] positive & negative tests
  assertValidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, onchain_state_checks: [] },
    'executionQualityRollup with empty onchain_state_checks array',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      onchain_state_checks: {
        chain_id: 1,
        venue: 'univ3:ethereum',
        reorg_resync_count: 0,
        window_drift_count: 0,
        bloom_retry_timeouts: 0,
        last_verified_block: 100,
      },
    },
    'executionQualityRollup bare object onchain_state_checks must be rejected (array required)',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, onchain_state_checks: null },
    'executionQualityRollup null onchain_state_checks must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      onchain_state_checks: [
        {
          chain_id: 0,
          venue: 'univ3:ethereum',
          reorg_resync_count: 0,
          window_drift_count: 0,
          bloom_retry_timeouts: 0,
          last_verified_block: 100,
        },
      ],
    },
    'executionQualityRollup onchain_state_checks chain_id=0 must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      onchain_state_checks: [
        {
          chain_id: 1,
          venue: '',
          reorg_resync_count: 0,
          window_drift_count: 0,
          bloom_retry_timeouts: 0,
          last_verified_block: 100,
        },
      ],
    },
    'executionQualityRollup onchain_state_checks empty venue must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      onchain_state_checks: [
        {
          chain_id: 42161,
          venue: 'univ3:arbitrum',
          reorg_resync_count: -1,
          window_drift_count: 0,
          bloom_retry_timeouts: 0,
          last_verified_block: 100,
        },
      ],
    },
    'executionQualityRollup onchain_state_checks negative reorg_resync_count must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      onchain_state_checks: [
        {
          chain_id: 42161,
          venue: 'univ3:arbitrum',
          reorg_resync_count: 0,
          window_drift_count: 0,
          bloom_retry_timeouts: 0,
        },
      ],
    },
    'executionQualityRollup onchain_state_checks missing last_verified_block must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...minimalRollup,
      onchain_state_checks: [
        {
          chain_id: 42161,
          venue: 'univ3:arbitrum',
          reorg_resync_count: 0,
          window_drift_count: 0,
          bloom_retry_timeouts: 0,
          last_verified_block: 100,
          extra_onchain_field: true,
        },
      ],
    },
    'executionQualityRollup extra key inside onchain_state_checks item must be rejected',
  );

  for (const badDigest of ['abc', 'A'.repeat(64), 'g'.repeat(64), `${digest}0`]) {
    assertInvalidAgainstSchema(
      telemetrySchema,
      { ...minimalRollup, payload_digest: badDigest },
      `executionQualityRollup bad sha256 payload_digest "${badDigest}"`,
    );
  }

  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, extra_top_level_field: true },
    'executionQualityRollup unknown extra field',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, schema_version: 'monday.execution_quality_rollup.v2' },
    'executionQualityRollup unsupported schema_version',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, environment: 'testnet' },
    'executionQualityRollup invalid environment enum',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, realized_half_spread_p50_bps: -0.1 },
    'executionQualityRollup negative realized_half_spread_p50_bps',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, max_drawdown_pct: -1.0 },
    'executionQualityRollup negative max_drawdown_pct',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, top_symbol_share_pct: 100.1 },
    'executionQualityRollup top_symbol_share_pct > 100',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, top_symbol_share_pct: -0.1 },
    'executionQualityRollup top_symbol_share_pct < 0',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, window_from: '2026-12-08' },
    'executionQualityRollup non-RFC3339 window_from',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, questdb_table_ref: '' },
    'executionQualityRollup empty questdb_table_ref',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...minimalRollup, execution_receipt_ids: ['rcpt:exec:ok', ''] },
    'executionQualityRollup empty string inside execution_receipt_ids',
  );
});

test('contracts/monday-cold-execution-telemetry.v1.schema.json validates monday.account_ledger_projection.v1 positive and negative payloads', () => {
  const telemetrySchema = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-cold-execution-telemetry.v1.schema.json'), 'utf8'));
  const digest = 'f'.repeat(64);

  const baseProjection = {
    schema_version: 'monday.account_ledger_projection.v1',
    projected_at: '2026-12-09T04:05:00Z',
    hot_path_foundry_calls_forbidden: true,
    ledger_sequence: 4207,
    strategy_version_id: 'sv:strategy-b-gbdt-v2',
    account_id: 'acct:paper-bybit-tokyo-v2',
    venue_id: 'venue:bybit-usdt-perps',
    portfolio_id: 'pf:paper-strategy-b-gbdt-v2',
    account_mode: 'PAPER_ONLY_ZERO_REAL_MONEY',
    positions: [
      {
        symbol: 'BTCUSDT',
        venue_symbol: 'BTCUSDT',
        exact_decimal_qty: '0.015',
        vwap_price: '96250.50',
        realized_pnl_usd: '42.1850',
        unrealized_pnl_usd: '-3.1200',
        updated_at: '2026-12-09T04:04:58.250Z',
      },
      {
        symbol: 'ETHUSDT',
        venue_symbol: 'ETHUSDT',
        exact_decimal_qty: '-0.500',
        vwap_price: '3680.25',
        realized_pnl_usd: '-11.00',
        unrealized_pnl_usd: '8.75',
        updated_at: '2026-12-09T04:04:59Z',
      },
    ],
    open_orders: [
      {
        order_id: 'bybit-paper-ord-9001',
        client_order_id: 'monday-cli-9001',
        symbol: 'SOLUSDT',
        side: 'Buy',
        order_type: 'Limit',
        tif: 'PostOnly',
        reduce_only: false,
        limit_price: '218.45',
        original_qty: '2.5',
        filled_qty: '0.5',
        remaining_qty: '2.0',
        state: 'PartiallyFilled',
      },
      {
        order_id: 'bybit-paper-ord-9002',
        client_order_id: 'monday-cli-9002',
        symbol: 'BTCUSDT',
        side: 'Sell',
        order_type: 'Market',
        tif: 'IOC',
        reduce_only: true,
        limit_price: null,
        original_qty: '0.015',
        filled_qty: '0',
        remaining_qty: '0.015',
        state: 'PendingNew',
      },
    ],
    reconciliation: {
      exchange_reconciled: true,
      mismatch_count: 0,
      last_reconciled_at: '2026-12-09T04:04:55Z',
    },
    monday_v2_refs: {
      execution_venue_ref: 'venue:bybit-usdt-perps',
      trading_account_ref: 'acct:paper-bybit-tokyo-v2',
      strategy_version_ref: 'sv:strategy-b-gbdt-v2',
      portfolio_ref: 'pf:paper-strategy-b-gbdt-v2',
      latest_snapshot_ref: 'snap:paper-b-v2-20261209T0400',
      latest_receipt_ref: 'rcpt:exec:dep-001:rev-3:activate',
    },
    payload_digest: digest,
  };
  assertValidAgainstSchema(telemetrySchema, baseProjection, 'full accountLedgerProjection');

  const { latest_snapshot_ref: _s, latest_receipt_ref: _r, ...requiredRefsOnly } = baseProjection.monday_v2_refs;
  assertValidAgainstSchema(
    telemetrySchema,
    {
      ...baseProjection,
      ledger_sequence: 0,
      positions: [],
      open_orders: [],
      monday_v2_refs: requiredRefsOnly,
    },
    'empty accountLedgerProjection with optional monday_v2_refs omitted',
  );
  assertValidAgainstSchema(
    telemetrySchema,
    {
      ...baseProjection,
      monday_v2_refs: { ...requiredRefsOnly, latest_snapshot_ref: null, latest_receipt_ref: null },
    },
    'accountLedgerProjection with optional monday_v2_refs explicitly null',
  );

  for (const account_mode of ['PAPER_ONLY_ZERO_REAL_MONEY', 'SHADOW', 'LIVE_SMALL', 'LIVE']) {
    assertValidAgainstSchema(
      telemetrySchema,
      { ...baseProjection, account_mode },
      `accountLedgerProjection account_mode=${account_mode}`,
    );
  }
  for (const state of ['PendingNew', 'Accepted', 'PartiallyFilled', 'CancelPending']) {
    assertValidAgainstSchema(
      telemetrySchema,
      { ...baseProjection, open_orders: [{ ...baseProjection.open_orders[0], state }] },
      `accountLedgerProjection open_order state=${state}`,
    );
  }

  // Negative cases
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...baseProjection, hot_path_foundry_calls_forbidden: false },
    'accountLedgerProjection hot_path_foundry_calls_forbidden=false must be rejected (§7.3 / ADR-0005)',
  );
  const { hot_path_foundry_calls_forbidden: _omitAirgap, ...noAirgapFlag } = baseProjection;
  assertInvalidAgainstSchema(
    telemetrySchema,
    noAirgapFlag,
    'accountLedgerProjection missing hot_path_foundry_calls_forbidden must be rejected',
  );

  for (const badQty of ['abc', 'NaN', 'Infinity', '1e-4', '01.5', '.5', '5.', '+1.0', '', 0.015]) {
    assertInvalidAgainstSchema(
      telemetrySchema,
      {
        ...baseProjection,
        positions: [{ ...baseProjection.positions[0], exact_decimal_qty: badQty }],
      },
      `accountLedgerProjection non-decimal exact_decimal_qty (${JSON.stringify(badQty)}) must be rejected`,
    );
  }

  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...baseProjection,
      positions: [{ ...baseProjection.positions[0], vwap_price: '-100.00' }],
    },
    'accountLedgerProjection negative vwap_price must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...baseProjection,
      open_orders: [{ ...baseProjection.open_orders[0], original_qty: 'not-a-decimal' }],
    },
    'accountLedgerProjection non-decimal open_order original_qty must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...baseProjection,
      open_orders: [{ ...baseProjection.open_orders[0], remaining_qty: '-0.1' }],
    },
    'accountLedgerProjection negative open_order remaining_qty must be rejected',
  );

  for (const badState of ['Filled', 'Canceled', 'Rejected', 'Expired', 'Open']) {
    assertInvalidAgainstSchema(
      telemetrySchema,
      {
        ...baseProjection,
        open_orders: [{ ...baseProjection.open_orders[0], state: badState }],
      },
      `accountLedgerProjection invalid open_order state "${badState}" must be rejected`,
    );
  }

  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...baseProjection,
      open_orders: [{ ...baseProjection.open_orders[0], side: 'LONG' }],
    },
    'accountLedgerProjection invalid open_order side must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...baseProjection,
      open_orders: [{ ...baseProjection.open_orders[0], tif: 'GTX' }],
    },
    'accountLedgerProjection invalid open_order tif must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...baseProjection, account_mode: 'paper' },
    'accountLedgerProjection invalid account_mode must be rejected',
  );

  const { portfolio_ref: _omitPortfolioRef, ...incompleteRefs } = requiredRefsOnly;
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...baseProjection, monday_v2_refs: incompleteRefs },
    'accountLedgerProjection missing required monday_v2_refs.portfolio_ref must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...baseProjection, monday_v2_refs: { ...requiredRefsOnly, latest_snapshot_ref: '' } },
    'accountLedgerProjection empty latest_snapshot_ref must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...baseProjection, monday_v2_refs: { ...requiredRefsOnly, unknown_ref: 'x' } },
    'accountLedgerProjection extra key in monday_v2_refs must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...baseProjection, ledger_sequence: -1 },
    'accountLedgerProjection negative ledger_sequence must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...baseProjection, reconciliation: { ...baseProjection.reconciliation, mismatch_count: -1 } },
    'accountLedgerProjection negative reconciliation mismatch_count must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...baseProjection, payload_digest: 'bad-sha' },
    'accountLedgerProjection bad payload_digest must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...baseProjection, unknown_extra: 1 },
    'accountLedgerProjection unknown top-level field must be rejected',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...baseProjection,
      fill_markouts_bps: { h0s: '0', h1s: '0', h2s: '0', h4s: '0', h8s: '0', h16s: '0', sample_count: 0 },
    },
    'accountLedgerProjection must reject executionQualityRollup-only fill_markouts_bps',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    { ...baseProjection, onchain_state_checks: [] },
    'accountLedgerProjection must reject executionQualityRollup-only onchain_state_checks',
  );
  assertInvalidAgainstSchema(
    telemetrySchema,
    {
      ...baseProjection,
      positions: [{ ...baseProjection.positions[0], extra_pos_field: true }],
    },
    'accountLedgerProjection unknown position field must be rejected',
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

test('zero secrets, private keys, tokens, DSNs, public IPv4 addresses or personal paths in contracts/ and research-pipeline/', () => {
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

    if (rel.startsWith('research-pipeline/') || rel.startsWith('contracts/')) {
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
  assert.ok(shFiles.length >= 3, 'expected at least 3 .sh scripts in research-pipeline/');
  assert.ok(pyFiles.length >= 18, 'expected python worker/lib/paper scripts in research-pipeline/');
  assert.ok(configFiles.length >= 2, 'expected active study configs in research-pipeline/configs/');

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

test('research-pipeline/consolidate_seam.py emits a valid historical V1 archive that the V3 verifier rejects', () => {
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

    assert.throws(() => verifyManifestIndex(outDir, { requireIndex: true }), /Unsupported .*schemaVersion/);
    const seamSchema = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-foundry-seam.v1.schema.json'), 'utf8'));
    const index = JSON.parse(readFileSync(join(outDir, 'manifest-index.json'), 'utf8'));
    assertValidAgainstSchema(seamSchema, index, 'consolidate_seam manifest-index.json');
    for (const [domain, count] of [['Data', 1], ['Research', 2]]) { // Evidence + synthesized Finding
      const entry = index.domains[domain];
      const path = join(outDir, entry.file);
      const manifest = JSON.parse(readFileSync(path, 'utf8'));
      assertValidAgainstSchema(seamSchema, manifest, entry.file);
      assert.equal(entry.sha256, sha256File(path));
      assert.equal(entry.recordCount, count);
      assert.equal(Object.values(manifest.records).flat().length, count);
      assert.equal(entry.complete, manifest.complete);
    }
  } finally {
    rmSync(workDir, { recursive: true, force: true });
  }
});

test('ARCHITECTURE.md and README.md link directly to contracts and research-pipeline docs', () => {
  const arch = readFileSync(ARCHITECTURE_MD, 'utf8');
  const readme = readFileSync(join(REPO_ROOT, 'README.md'), 'utf8');

  for (const needle of [
    'contracts/README.md',
    'research-pipeline/README.md',
    'monday-foundry-seam/v3',
    'monday.runtime_bundle.v1',
    'monday-execution-receipt/v3',
    'monday-cold-execution-telemetry.v1.schema.json',
    'monday.execution_quality_rollup.v1',
    'monday.account_ledger_projection.v1',
    'QuestDB',
    'hot_path_foundry_calls_forbidden',
    '§7.3',
  ]) {
    assert.ok(arch.includes(needle), `ARCHITECTURE.md must reference ${needle}`);
  }
  for (const link of ['ARCHITECTURE.md', 'contracts/README.md', 'research-pipeline/README.md']) {
    assert.ok(readme.includes(link), `README.md must link to ${link}`);
  }
});

test('contracts/monday-execution-receipt.v2.schema.json validates v2 PersistedExecutionReceipt with bound requestedDeployment', () => {
  const receiptV2 = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-execution-receipt.v2.schema.json'), 'utf8'));
  assertOnlySupportedKeywords(receiptV2);
  assert.equal(receiptV2.$schema, 'https://json-schema.org/draft/2020-12/schema');
  assert.equal(receiptV2.$defs.persistedExecutionReceipt.properties.schemaVersion.const, 'monday-execution-receipt/v2');

  const digest = 'a'.repeat(64);
  const codeDigest = 'b'.repeat(64);
  const configDigest = 'c'.repeat(64);
  const modelDigest = 'd'.repeat(64);

  const wireReceipt = {
    receiptId: 'rcpt:exec:dep-002:rev-4:activate',
    title: 'ActivateStrategy receipt for dep-002 (activated)',
    operationId: 'monday-executor:ActivateStrategy',
    externalId: 'monday:dep-002:rev-4',
    providerRef: 'monday-runtime',
    status: 'activated',
    sequence: 1,
    observedAt: '2026-12-28T05:00:00Z',
    payloadDigest: digest,
    verifiedSource: 'monday-executor:gcp-exec-1',
  };

  const persistedV2 = {
    schemaVersion: 'monday-execution-receipt/v2',
    deploymentId: 'dep-002',
    revision: '4',
    idempotencyKey: 'dep-002:4',
    isFixture: false,
    evidence: {
      requestedDeployment: {
        deploymentId: 'dep-002',
        title: 'Shadow deployment',
        state: 'Activating',
        revision: '4',
        strategyVersionRef: 'strat:v2',
        targetPortfolioRef: 'port:shadow',
        tradingAccountRef: null,
        targetRuntimeDeploymentRef: 'runtime:shadow-1',
        environmentRef: 'shadow',
        allocationProposalRef: 'alloc:1',
        riskAssessmentRef: 'risk:1',
        approvalRef: 'appr:1',
        configDigest,
        externalDeploymentId: 'monday:dep-002:rev-4',
      },
      verifiedSource: 'monday-executor:gcp-exec-1',
      modelDigest,
      isFixture: false,
      deploymentId: 'dep-002',
      revision: '4',
      idempotencyKey: 'dep-002:4',
      operationId: 'monday-executor:ActivateStrategy',
      externalId: 'monday:dep-002:rev-4',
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
      observedAt: '2026-12-28T05:00:00Z',
    },
    receiptInput: wireReceipt,
    confirmationAction: {
      action: 'RecordDeploymentActivated',
      deployment_id: 'dep-002',
      receipt_id: wireReceipt.receiptId,
      external_deployment_id: wireReceipt.externalId,
    },
    submitted: true,
    submittedAt: '2026-12-28T05:00:02Z',
  };

  assertValidAgainstSchema(receiptV2, persistedV2, 'disk PersistedExecutionReceipt v2');
  assertInvalidAgainstSchema(
    receiptV2,
    { ...persistedV2, schemaVersion: 'monday-execution-receipt/v1' },
    'v2 schema must reject v1 schemaVersion',
  );
  const { requestedDeployment: _dropped, ...evidenceWithoutBinding } = persistedV2.evidence;
  assertInvalidAgainstSchema(
    receiptV2,
    { ...persistedV2, evidence: evidenceWithoutBinding },
    'v2 schema must require requestedDeployment in ReceiptEvidence',
  );
});
