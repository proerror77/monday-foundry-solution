// Research-only adapter. Foundry owns invocation identity, classification and model lineage.
import { execFile } from 'node:child_process';
import { timingSafeEqual } from 'node:crypto';
import { constants, existsSync, realpathSync } from 'node:fs';
import { lstat, open, realpath } from 'node:fs/promises';
import { createServer } from 'node:http';
import { isDeepStrictEqual } from 'node:util';
import { homedir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { foundryComputeEndpointRid } from '@mdn-foundry/engine/packages/core/rid.js';
import { allowsClassification, classificationSchema } from '@mdn-foundry/engine/packages/ontology/classification.js';
import { readBearerToken, unifiedClient } from '../solution-v2/integrations/foundry-target.mjs';
import { endpointIssue, inspectInvocation, verifiedModel } from './evolve_registry.mjs';
import { check, sha } from './research_outputs.mjs';

export const inferenceInputSchema = { type: 'object', required: [
  'op', 'modelArtifactId', 'modelArtifactDigest', 'feature', 'signal', 'availableMs', 'decisionMs',
] };
export const inferenceOutputSchema = { type: 'object', required: ['modelArtifactId', 'modelArtifactDigest', 'prediction'] };

export async function checkInferenceRelease(reader, release) {
  const current = await reader.service('list_resources', { limit: 1 });
  check(current?.ontology === 'MondayV2' && current.owner === 'org:monday' && current.ontologyRelease === release,
    'Inference release mismatch');
  return current.owner;
}

export function inferenceSpec(port) {
  check(Number.isInteger(port) && port > 0 && port <= 65535, 'Invalid inference port');
  const base = 'http://127.0.0.1:' + port;
  return {
    name: 'monday-research-inference', version: '1.0.0', kind: 'ml_model', executionMode: 'sync',
    endpointUrl: base + '/predict', healthUrl: base + '/health', secretRef: 'monday-research-inference-v1',
    authHeader: 'Authorization', authPrefix: 'Bearer ', timeoutMs: 30_000, maxResponseBytes: 65536,
    classification: { sensitivity: 'INTERNAL', compartments: [] },
    inputSchema: inferenceInputSchema, outputSchema: inferenceOutputSchema, boundFunctions: [],
  };
}

const uuid = value => typeof value === 'string' && /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/.test(value);
const hash = value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);
const exact = (obj, keys) => obj && typeof obj === 'object' && !Array.isArray(obj) &&
  Object.keys(obj).length === keys.length && keys.every(key => Object.hasOwn(obj, key));

// Match the registered contract before serving. A strategy-specific binding changes the contract.
export function matchesInference(endpoint, expectedPort) {
  const port = Number(/^http:\/\/127\.0\.0\.1:([0-9]{1,5})\/predict$/.exec(endpoint?.endpointUrl)?.[1]);
  if (!port || port > 65535 || (expectedPort !== undefined && port !== expectedPort)) return false;
  const spec = inferenceSpec(port);
  return endpoint.status === 'active' && !endpointIssue(endpoint, 'inference') &&
    uuid(endpoint.id) && endpoint.rid === foundryComputeEndpointRid(endpoint.id) &&
    endpoint.reloadUrl === null && endpoint.reloadTimeoutMs === null && endpoint.requireVerifiedReload === false &&
    Object.entries(spec).every(([key, value]) => isDeepStrictEqual(endpoint[key], value)) &&
    endpoint.configDigest === digest({ ontology: 'MondayV2', ...spec });
}

async function localFile(path, maxSize, privateFile = false) {
  const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const info = await handle.stat();
    check(info.isFile() && info.uid === process.getuid() && info.nlink === 1 &&
      !(info.mode & (privateFile ? 0o077 : 0o022)) && info.size > 0 && info.size <= maxSize, 'Unsafe local file');
    const buffer = Buffer.alloc(info.size + 1);
    const { bytesRead } = await handle.read(buffer);
    check(bytesRead === info.size, 'Changed local file');
    return buffer.subarray(0, bytesRead);
  } finally {
    await handle.close();
  }
}

// A redacted Registry response cannot attest which release the running worker serves.
export async function checkInferenceHealth(body, port, identity, tokenFile) {
  const error = 'Inference release not confirmed';
  if (body == null) {
    try {
      const spec = inferenceSpec(port);
      const token = (await localFile(tokenFile, 4097, true)).toString('utf8').trim();
      check(/^\S{32,4096}$/.test(token), error);
      const response = await fetch(spec.healthUrl, {
        redirect: 'error', signal: AbortSignal.timeout(spec.timeoutMs),
        headers: { authorization: 'Bearer ' + token, 'x-mdn-ontology': 'MondayV2', 'x-mdn-compute-endpoint-rid': identity.rid },
      });
      check(response.status === 200, error);
      const chunks = [];
      let size = 0;
      for await (const chunk of response.body) {
        size += chunk.length;
        check(size <= spec.maxResponseBytes, error);
        chunks.push(chunk);
      }
      body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
    } catch {
      throw new Error(error);
    }
  }
  check(body?.healthy === true && body.ontologyRelease === identity.release, error);
}

async function privateDirectory(directory) {
  const info = await lstat(directory);
  check(info.isDirectory() && info.uid === process.getuid() && !(info.mode & 0o077) &&
    await realpath(directory) === resolve(directory), 'Expected a private model directory');
}

// Reuse the worker's model validation and action selection. Only data crosses stdin.
const workerPath = fileURLToPath(new URL('./evolve_endpoint.py', import.meta.url));
const predictAction = `
import json, runpy, sys
worker = runpy.run_path(sys.argv[1])
model, signal = json.load(sys.stdin.buffer)
print(json.dumps(worker["predict"](model, signal), allow_nan=False))
`;

async function policyPrediction(bytes, training, input) {
  const raw = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
  const model = JSON.parse(raw);
  check(model?.kind === 'dlrl_dqn_v1' && model.feature === input.feature && model.trainingRunId === training.id &&
    model.trainingSnapshot === training.datasetSnapshotDigest && Number.isSafeInteger(model.trainingEndMs) &&
    model.trainingEndMs > 0 && model.trainingEndMs <= input.availableMs &&
    exact(training.hyperparameters, ['learningRate']) && Number.isFinite(model.learningRate) &&
    model.learningRate === training.hyperparameters.learningRate, 'Unsupported model or input');

  const output = await new Promise((resolve, reject) => {
    const child = execFile('python3', ['-I', '-c', predictAction, workerPath], {
      env: { PATH: process.env.PATH }, timeout: 5000, killSignal: 'SIGKILL', maxBuffer: 4096,
    }, (error, stdout) => error ? reject(error) : resolve(stdout));
    child.stdin.on('error', reject).end(`[${raw},${JSON.stringify(input.signal)}]`);
  });
  const action = JSON.parse(output);
  check([-1, 0, 1].includes(action), 'Invalid policy output');
  return action;
}

async function predict(client, directory, endpoint, request, now) {
  const { input, invocationId } = request;
  const { modelArtifactId, modelArtifactDigest } = input;
  check(exact(input, inferenceInputSchema.required) && input.op === 'predict' &&
    uuid(modelArtifactId) && hash(modelArtifactDigest) &&
    typeof input.feature === 'string' && input.feature.length > 0 && input.feature.length <= 128 &&
    Number.isFinite(input.signal) && Number.isSafeInteger(input.availableMs) && Number.isSafeInteger(input.decisionMs) &&
    input.availableMs <= input.decisionMs && input.decisionMs <= now &&
    input.decisionMs - input.availableMs <= 60_000, 'Invalid inference input');

  const pending = await client.service('get_compute_invocation', { invocationId });
  check(pending.id === invocationId && pending.invocationId === invocationId && pending.ontology === 'MondayV2' &&
    pending.status === 'pending' && pending.endpointId === endpoint.id && pending.endpointRid === endpoint.rid &&
    pending.endpointConfigDigest === endpoint.configDigest && pending.inputDigest === digest(input) &&
    pending.modelBindingId === null && pending.modelArtifactDigest === null && pending.functionName === null,
  'Missing unbound invocation');

  const { model, training } = await verifiedModel(client, modelArtifactId, modelArtifactDigest);
  check(model.artifactKind === 'weights_bundle' && uuid(training.invocationId) && hash(training.datasetSnapshotDigest),
    'Missing training invocation');
  const trained = await inspectInvocation(client, training.invocationId);
  check(trained.result.artifactDigest === modelArtifactDigest && trained.result.artifactUri === model.artifactUri &&
    trained.result.datasetSnapshotDigest === training.datasetSnapshotDigest, 'Training artifact mismatch');
  // Foundry applies the endpoint label to unbound results. Do not downgrade a private artifact.
  const label = classificationSchema.parse(pending.classification);
  for (const record of [model, training, trained]) {
    check(allowsClassification(label, classificationSchema.parse(record.classification)), 'Insufficient output classification');
  }

  await privateDirectory(directory);
  const bytes = await localFile(join(directory, modelArtifactDigest), 64 * 1024);
  check(sha(bytes) === modelArtifactDigest, 'Changed model');
  return { modelArtifactId, modelArtifactDigest, prediction: await policyPrediction(bytes, training, input) };
}

async function readRequest(req, endpoint, release) {
  check(req.headers['content-type']?.split(';')[0] === 'application/json', 'Expected JSON');
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    check(size <= 16 * 1024, 'Oversized request');
    chunks.push(chunk);
  }
  const body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
  check(exact(body, ['invocationId', 'ontology', 'ontologyRelease', 'endpointRid', 'functionName', 'executionMode', 'input']) &&
    body.ontology === 'MondayV2' && body.ontologyRelease === release && body.endpointRid === endpoint.rid &&
    body.executionMode === 'sync' && body.functionName === null && uuid(body.invocationId) &&
    body.invocationId === req.headers['x-mdn-compute-invocation-id'], 'Unexpected prediction envelope');
  return body;
}

export async function inferenceServer({ client, endpointId, directory, release, token, port, now = Date.now }) {
  check(uuid(endpointId) && hash(release) && typeof token === 'string' && /^\S{32,4096}$/.test(token) &&
    Number.isInteger(port) && port >= 0 && port <= 65535, 'Invalid inference settings');
  await privateDirectory(directory);
  const auth = Buffer.from('Bearer ' + token);
  const rid = foundryComputeEndpointRid(endpointId);
  const server = createServer({ requestTimeout: 15_000, headersTimeout: 10_000 }, async (req, res) => {
    const send = (status, body) => {
      res.writeHead(status, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      res.end(JSON.stringify(body));
    };
    const health = req.method === 'GET' && req.url === '/health';
    try {
      const supplied = Buffer.from(req.headers.authorization ?? '');
      if (supplied.length !== auth.length || !timingSafeEqual(auth, supplied) ||
          req.headers['x-mdn-ontology'] !== 'MondayV2' || req.headers['x-mdn-compute-endpoint-rid'] !== rid) {
        return send(403, { error: 'Not authorized' });
      }
      if (health) {
        await checkInferenceRelease(client, release);
        return send(200, { healthy: true, ontologyRelease: release });
      }
      if (req.method !== 'POST' || req.url !== '/predict') return send(404, { error: 'Unknown operation' });
      const body = await readRequest(req, { rid }, release);
      const owner = await checkInferenceRelease(client, release);
      const boundPort = server.address().port;
      const { items } = await client.service('list_compute_endpoints', { name: inferenceSpec(boundPort).name, limit: 2 });
      const [endpoint] = items;
      check(items.length === 1 && endpoint.id === endpointId && endpoint.owner === owner && matchesInference(endpoint, boundPort),
        'Unbound research endpoint required');
      const result = await predict(client, directory, endpoint, body, now());
      await checkInferenceRelease(client, release);
      res.setHeader('x-mdn-served-model-digest', result.modelArtifactDigest);
      return send(200, result);
    } catch {
      if (health) return send(503, { healthy: false });
      return send(422, { error: 'Research prediction unavailable' });
    }
  });
  server.maxConnections = 16;
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, '127.0.0.1', resolve);
  });
  return server;
}

export async function inferenceMain() {
  const env = process.env;
  const endpointId = env.MONDAY_RESEARCH_INFERENCE_ENDPOINT_ID;
  check(!env.MONDAY_INFERENCE_ENDPOINT_RID || foundryComputeEndpointRid(endpointId) === env.MONDAY_INFERENCE_ENDPOINT_RID,
    'Endpoint identity mismatch');
  const client = unifiedClient({
    baseUrl: env.FOUNDRY_URL || 'http://127.0.0.1:4780', organization: 'monday', ontology: 'MondayV2',
    token: readBearerToken({ tokenFile: env.FOUNDRY_RESEARCH_TOKEN_FILE || join(homedir(), '.config/monday/foundry-research.token') }),
    fetchImpl: (url, init) => fetch(url, { ...init, redirect: 'error', signal: AbortSignal.timeout(5000) }),
  });
  const token = (await localFile(env.MONDAY_INFERENCE_TOKEN_FILE, 4097, true)).toString('utf8').trim();
  const server = await inferenceServer({ client, endpointId, token, directory: env.MONDAY_INFERENCE_MODEL_DIR,
    release: env.MONDAY_ONTOLOGY_RELEASE, port: Number(env.MONDAY_INFERENCE_PORT) });
  console.log(JSON.stringify({ endpointId, port: server.address().port }));
  return server;
}

if (process.argv[1] && existsSync(process.argv[1]) && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  inferenceMain().catch(() => {
    console.error('Research inference startup failed');
    process.exitCode = 1;
  });
}
