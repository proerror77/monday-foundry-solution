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

test('contracts/ JSON schemas parse cleanly and align with MondayV2 definitions', () => {
  const jsonFiles = walkFiles(CONTRACTS_DIR).filter(f => f.endsWith('.json'));
  assert.ok(jsonFiles.length >= 4, 'expected 3 JSON schemas plus parity spec in contracts/');
  for (const file of jsonFiles) {
    assert.doesNotThrow(() => JSON.parse(readFileSync(file, 'utf8')), `${relative(REPO_ROOT, file)} must parse as JSON`);
  }

  // 1. monday-foundry-seam/v1
  const seam = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-foundry-seam.v1.schema.json'), 'utf8'));
  assert.equal(seam.$schema, 'https://json-schema.org/draft/2020-12/schema');
  assert.equal(seam.$defs.manifestIndex.properties.schemaVersion.const, MANIFEST_INDEX_SCHEMA_VERSION);
  assert.deepEqual(seam.$defs.domainName.enum, DOMAIN_SOURCE_DOMAINS);
  const schemaRecordTypes = Object.keys(seam.$defs.domainManifest.properties.records.properties).sort();
  assert.deepEqual(schemaRecordTypes, [...DOMAIN_SOURCE_TYPES].sort(), 'domainManifest records must match all 37 DOMAIN_SOURCE_TYPES 1:1');

  // 2. monday-execution-receipt/v1
  const receipt = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-execution-receipt.v1.schema.json'), 'utf8'));
  assert.equal(receipt.$schema, 'https://json-schema.org/draft/2020-12/schema');
  assert.equal(receipt.additionalProperties, false);
  assert.equal(receipt.properties.schemaVersion.const, 'monday-execution-receipt/v1');
  for (const field of ['idempotencyKey', 'deploymentId', 'revision', 'operationId', 'status', 'observedAt', 'payloadDigest', 'verifiedSource']) {
    assert.ok(receipt.required.includes(field), `monday-execution-receipt/v1 must require ${field}`);
    assert.ok(Object.hasOwn(receipt.properties, field), `monday-execution-receipt/v1 must define ${field}`);
  }
  assert.equal(receipt.properties.payloadDigest.pattern, '^[a-f0-9]{64}$');

  // 3. monday.runtime_bundle.v1 + SignedDeploymentEnvelope
  const bundle = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-runtime-bundle.v1.schema.json'), 'utf8'));
  assert.equal(bundle.$schema, 'https://json-schema.org/draft/2020-12/schema');
  assert.equal(bundle.additionalProperties, false);
  assert.equal(bundle.properties.schema_version.const, 'monday.runtime_bundle.v1');
  const expectedBundleFields = [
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
  const envelope = bundle.$defs.signed_deployment_envelope;
  assert.equal(envelope.additionalProperties, false);
  assert.equal(envelope.properties.algorithm.const, 'ed25519');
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
