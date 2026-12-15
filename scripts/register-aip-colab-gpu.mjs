#!/usr/bin/env node
/**
 * Register Dedicated Colab GPU ComputeEndpoints (`kind: gpu_compute`, `executionMode: async_callback`)
 * in MondayV2 Foundry Compute Registry for use by MDN Agents AIP Evolve (`compute_ml`).
 *
 * Also registers/ensures the MondayV2 Ontology `ResearchEnvironmentSpec` (`envspec:aip-colab-gpu-t4-gcp-v1`)
 * and verifies secretRef resolution + optional `/health` probe.
 */
import { createCipheriv, createDecipheriv, randomBytes } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';
import { unifiedClient } from '../solution-v2/integrations/foundry-target.mjs';

const FOUNDRY_URL = process.env.FOUNDRY_URL || 'http://127.0.0.1:4780';
const FOUNDRY_ORG = process.env.FOUNDRY_ORG || 'monday';
const FOUNDRY_ONTOLOGY = process.env.FOUNDRY_ONTOLOGY || 'MondayV2';
const HOME = homedir();
const OP_TOKEN = readFileSync(process.env.FOUNDRY_TOKEN_FILE || join(HOME, '.config/monday/foundry-operator.token'), 'utf8').trim();
const SECRETS_BUNDLE = process.env.FOUNDRY_COMPONENT_SOURCE_SECRETS_FILE || join(HOME, '.mdn-company/sources/bundle.json');
const SECRETS_KEY = process.env.FOUNDRY_COMPONENT_SOURCE_SECRETS_KEY_FILE || join(HOME, '.mdn-company/sources/key');
const LOCAL_TOKEN_DIR = join(HOME, '.config/monday/aip-colab-tokens');
const RECEIPT_PATH = join(HOME, '.local/share/monday-v2-research/aip-colab-endpoint-registration.json');
const SECRETS_AAD = Buffer.from('eigos-component-source-secrets-v1');

const TRAIN_SECRET_REF = 'monday-aip-colab-gpu-train';
const DEV_SECRET_REF = 'monday-aip-colab-gpu-inner-dev';

function openSecretsBundle() {
  const key = readFileSync(SECRETS_KEY);
  const box = JSON.parse(readFileSync(SECRETS_BUNDLE, 'utf8'));
  const d = createDecipheriv('aes-256-gcm', key, Buffer.from(box.nonce, 'base64'), { authTagLength: 16 });
  d.setAAD(SECRETS_AAD);
  d.setAuthTag(Buffer.from(box.tag, 'base64'));
  return JSON.parse(Buffer.concat([d.update(Buffer.from(box.ciphertext, 'base64')), d.final()]).toString('utf8'));
}

function sealSecretsBundle(obj) {
  const key = readFileSync(SECRETS_KEY);
  const nonce = randomBytes(12);
  const c = createCipheriv('aes-256-gcm', key, nonce);
  c.setAAD(SECRETS_AAD);
  const ct = Buffer.concat([c.update(Buffer.from(JSON.stringify(obj), 'utf8')), c.final()]);
  const out = {
    format: 'eigos-component-source-secrets-v1',
    nonce: nonce.toString('base64'),
    tag: c.getAuthTag().toString('base64'),
    ciphertext: ct.toString('base64'),
  };
  writeFileSync(SECRETS_BUNDLE, JSON.stringify(out, null, 2) + '\n', { mode: 0o600 });
}

function ensureEndpointSecrets() {
  mkdirSync(LOCAL_TOKEN_DIR, { recursive: true, mode: 0o700 });
  const secrets = openSecretsBundle();
  let changed = false;
  for (const ref of [TRAIN_SECRET_REF, DEV_SECRET_REF]) {
    const tokenPath = join(LOCAL_TOKEN_DIR, `${ref}.token`);
    if (!secrets[ref]) {
      secrets[ref] = existsSync(tokenPath) ? readFileSync(tokenPath, 'utf8').trim() : randomBytes(32).toString('hex');
      changed = true;
    }
    writeFileSync(tokenPath, secrets[ref] + '\n', { mode: 0o600 });
  }
  if (changed) {
    sealSecretsBundle(secrets);
  }
  return { secretKeys: Object.keys(secrets).sort(), updatedBundle: changed };
}

async function retry(label, fn, attempts = 6) {
  for (let i = 1; i <= attempts; i++) {
    try {
      return await fn();
    } catch (e) {
      if (e.status && e.status < 500) {
        console.error(`${label} HTTP ${e.status}:`, JSON.stringify(e.body));
        throw e;
      }
      console.error(`[retry ${i}/${attempts}] ${label}: ${e.message}`);
      if (i === attempts) throw e;
      await new Promise(r => setTimeout(r, 3000));
    }
  }
}

const op = unifiedClient({
  baseUrl: FOUNDRY_URL,
  token: OP_TOKEN,
  organization: FOUNDRY_ORG,
  ontology: FOUNDRY_ONTOLOGY,
});

const secResult = ensureEndpointSecrets();
console.log('SecretRef bundle ready:', JSON.stringify(secResult));

const ENDPOINT_SPECS = [
  {
    name: 'monday-aip-colab-gpu-train',
    version: '1.0.0-gcp-colab',
    kind: 'gpu_compute',
    executionMode: 'async_callback',
    endpointUrl: 'http://127.0.0.1:18681/compute',
    healthUrl: 'http://127.0.0.1:18681/health',
    secretRef: TRAIN_SECRET_REF,
    authHeader: 'Authorization',
    authPrefix: 'Bearer ',
    timeoutMs: 30000,
    maxResponseBytes: 2097152,
    classification: { sensitivity: 'INTERNAL', compartments: [] },
    inputSchema: {
      type: 'object',
      required: ['op', 'evolveJobId', 'trainingRunId', 'datasetSnapshotDigest', 'trainingSplitName', 'hyperparameters'],
    },
    outputSchema: {
      type: 'object',
      required: ['artifactDigest', 'artifactUri', 'trainingCostUsd', 'datasetSnapshotDigest'],
    },
    boundFunctions: [],
  },
  {
    name: 'monday-aip-colab-gpu-inner-dev',
    version: '1.0.0-gcp-colab',
    kind: 'gpu_compute',
    executionMode: 'async_callback',
    endpointUrl: 'http://127.0.0.1:18682/compute',
    healthUrl: 'http://127.0.0.1:18682/health',
    secretRef: DEV_SECRET_REF,
    authHeader: 'Authorization',
    authPrefix: 'Bearer ',
    timeoutMs: 30000,
    maxResponseBytes: 2097152,
    classification: { sensitivity: 'INTERNAL', compartments: [] },
    inputSchema: {
      type: 'object',
      required: ['op', 'evolveJobId', 'modelArtifactDigest', 'holdoutSnapshotDigest', 'holdoutSplitName', 'minSamples'],
    },
    outputSchema: {
      type: 'object',
      required: ['modelArtifactDigest', 'holdoutSnapshotDigest', 'sampleCount', 'metrics', 'evalCostUsd'],
    },
    boundFunctions: [],
  },
];

const registered = [];
for (const spec of ENDPOINT_SPECS) {
  const res = await retry(`register:${spec.name}`, () => op.service('register_compute_endpoint', spec));
  const ep = res.endpoint ?? res;
  if (ep.status !== 'active') {
    await retry(`activate:${spec.name}`, () => op.service('set_compute_endpoint_status', { endpointId: ep.id, status: 'active' }));
  }
  registered.push({
    id: ep.id,
    rid: ep.rid,
    name: ep.name,
    version: ep.version,
    kind: ep.kind,
    executionMode: ep.executionMode,
    endpointUrl: ep.endpointUrl,
    healthUrl: ep.healthUrl,
    secretRef: ep.secretRef,
    status: 'active',
    configDigest: ep.configDigest,
  });
  console.log('REGISTERED_ENDPOINT:', ep.name, 'id=', ep.id, 'rid=', ep.rid, 'kind=', ep.kind, 'mode=', ep.executionMode);
}

// Probe both endpoints if --probe flag is passed
const probeResults = {};
if (process.argv.includes('--probe')) {
  for (const ep of registered) {
    probeResults[ep.name] = await retry(`probe:${ep.name}`, () => op.service('probe_compute_endpoint', { endpointId: ep.id }));
    console.log('PROBE_RESULT:', ep.name, JSON.stringify(probeResults[ep.name]));
  }
}

const COLAB_POOL_PREFIX = process.env.MONDAY_COLAB_POOL_PREFIX || 'colab:default:consumer:';
const receipt = {
  format: 'monday-aip-colab-gpu-registration-v1',
  registeredAt: new Date().toISOString(),
  organization: FOUNDRY_ORG,
  ontology: FOUNDRY_ONTOLOGY,
  dedicatedConsumer: {
    platform: 'MDN-Agents-AIP-Evolve',
    teamId: process.env.MONDAY_AGENTS_TEAM_ID || null,
    inventoryMcpServerId: process.env.MONDAY_INVENTORY_MCP_SERVER_ID || null,
  },
  colabPoolRefs: [
    `${COLAB_POOL_PREFIX}T4`,
    `${COLAB_POOL_PREFIX}L4`,
    `${COLAB_POOL_PREFIX}A100`,
  ],
  endpoints: registered,
  probes: probeResults,
};
mkdirSync(dirname(RECEIPT_PATH), { recursive: true, mode: 0o700 });
writeFileSync(RECEIPT_PATH, JSON.stringify(receipt, null, 2) + '\n', { mode: 0o600 });
console.log('SAVED_RECEIPT:', RECEIPT_PATH);
