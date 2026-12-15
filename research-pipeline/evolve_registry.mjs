// Controller-side Registry checks. Only MDN Agents submits compute invocations.
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { once } from 'node:events';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { existsSync, realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { readBearerToken, unifiedClient } from '../solution-v2/integrations/foundry-target.mjs';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const isDigest = value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);

function check(condition, reason) {
  if (!condition) throw new Error(reason);
}

export async function lookup(client, type, key, id) {
  check(typeof id === 'string' && id.length > 0, 'Missing ' + type + ' identity');
  const { items } = await client.query({ type, where: { [key]: id }, limit: 2 });
  check(items.length === 1 && items[0].properties[key] === id, 'Missing or ambiguous ' + type);
  return items[0].properties;
}

export async function inspectInvocation(client, invocationId) {
  const record = await client.service('get_compute_invocation', { invocationId });
  check(record.ontology === 'MondayV2' && record.id === invocationId &&
    (record.invocationId === undefined || record.invocationId === invocationId), 'Invocation identity mismatch');
  check(record.status === 'succeeded' && record.completedAt && record.result &&
    record.outputDigest === digest(record.result), 'Missing or invalid terminal result');
  return record;
}

async function provenance(client, service, args) {
  try {
    return await client.service(service, args);
  } catch (error) {
    if (error.status === 404) throw new Error('Registry provenance unavailable: ' + service);
    throw error;
  }
}

export async function verifiedModel(client, artifactId, expectedDigest) {
  const model = await provenance(client, 'get_model_artifact', { artifactId });
  check(model.ontology === 'MondayV2' && model.id === artifactId && isDigest(expectedDigest) &&
    model.artifactDigest === expectedDigest && model.trainingRunId, 'Model artifact mismatch');
  const training = await provenance(client, 'get_training_run', { trainingRunId: model.trainingRunId });
  check(training.ontology === 'MondayV2' && training.id === model.trainingRunId &&
    training.status === 'succeeded' && training.modelName === model.modelName &&
    training.targetVersion === model.modelVersion, 'Training record mismatch');
  return { model, training };
}

export async function inspectScoring(client, invocationId, artifactId) {
  const record = await inspectInvocation(client, invocationId);
  check(record.modelBindingId && !record.servedDigestMismatch, 'Scoring binding unavailable');
  const { model, training } = await verifiedModel(client, artifactId, record.modelArtifactDigest);
  check(model.modelName === record.modelName && model.modelVersion === record.modelVersion,
    'Scoring model version mismatch');
  return {
    invocationId, endpointId: record.endpointId, outputDigest: record.outputDigest,
    artifactId, trainingRunId: training.id, trainingInvocationId: training.invocationId ?? null,
    servedDigestVerified: record.servedModelArtifactDigest === model.artifactDigest,
  };
}

function validatePolicy(policy) {
  const { input, op } = policy;
  check(input?.op === op && ['train', 'evaluate_holdout'].includes(op), 'Unsupported operation');
  check(policy.endpointId && policy.endpointRid && policy.endpointName && policy.datasetVersionId &&
    Number.isFinite(policy.costUsd) && policy.costUsd >= 0 && Number.isFinite(policy.expiresAt),
  'Missing endpoint, snapshot or cost');
  check(policy.attemptId && policy.idempotencyKey && input.evolveJobId && isDigest(policy.snapshotDigest) &&
    isDigest(policy.release) && isDigest(policy.endpointConfigDigest), 'Incomplete attempt identity');
  check([policy.startMs, policy.endMs, policy.sealedFromMs].every(Number.isSafeInteger) &&
    policy.startMs < policy.endMs && policy.endMs <= policy.sealedFromMs, 'Invalid data window');
  if (op === 'train') {
    check(input.trainingSplitName === 'train' && input.datasetSnapshotDigest === policy.snapshotDigest &&
      input.trainingRunId, 'Training input mismatch');
  } else {
    check(input.holdoutSplitName === 'inner_development' && input.holdoutSnapshotDigest === policy.snapshotDigest &&
      input.primaryMetric === 'meanNetBps' && Number.isSafeInteger(input.minSamples) && input.minSamples > 0 &&
      isDigest(policy.modelDigest) && input.modelArtifactDigest === policy.modelDigest && input.modelArtifactId,
    'Development input mismatch');
  }
}

// The pilot calls its own authenticated worker directly, without a preselected strategy or model.
export function endpointIssue(endpoint) {
  if (endpoint.ontology !== 'MondayV2' || !endpoint.secretRef || endpoint.executionMode !== 'sync') {
    return 'incompatible_adapter';
  }
  if (endpoint.activeModelBinding !== null || !Array.isArray(endpoint.boundFunctions) || endpoint.boundFunctions.length) {
    return 'requires_unbound_endpoint';
  }
  return null;
}

function checkEndpoint(endpoint, policy) {
  const kinds = policy.op === 'train' ? ['optimizer', 'gpu_compute'] : ['optimizer', 'gpu_compute', 'ml_model'];
  check(endpoint && endpoint.id === policy.endpointId && endpoint.rid === policy.endpointRid &&
    endpoint.name === policy.endpointName && endpoint.status === 'active' && kinds.includes(endpoint.kind) &&
    !endpointIssue(endpoint) && endpoint.configDigest === policy.endpointConfigDigest, 'Registry endpoint mismatch');
}

async function approvedLease(client, policy, currentWorker = true) {
  const [plan, lease, snapshot, worker] = await Promise.all([
    lookup(client, 'ResearchPlanVersion', 'planVersionId', policy.planVersionId),
    lookup(client, 'ComputeLease', 'leaseId', policy.leaseId),
    lookup(client, 'DatasetVersion', 'snapshotId', policy.datasetVersionId),
    currentWorker ? readFile(new URL('./evolve_endpoint.py', import.meta.url)) : null,
  ]);
  check(policy.studyId && plan.studyRef === policy.studyId && plan.approvalState === 'approved' &&
    plan.proposedBy && plan.approvedBy && plan.proposedBy !== plan.approvedBy && isDigest(plan.codeDigest) &&
    (!currentWorker || plan.codeDigest === sha(worker)),
  'Independent plan approval or worker identity missing');
  check(Array.isArray(plan.datasetVersionRefs) && plan.datasetVersionRefs.includes(snapshot.snapshotId) &&
    snapshot.hash === policy.snapshotDigest, 'Snapshot outside approved plan');
  check(lease.studyRef === policy.studyId && plan.budgetRef && lease.budgetRef === plan.budgetRef,
    'Lease outside approved study budget');
  return { lease, codeDigest: plan.codeDigest };
}

export async function checkRegistry(client, policy, now = Date.now) {
  validatePolicy(policy);
  const [study, { lease }, endpoints] = await Promise.all([
    lookup(client, 'Study', 'studyId', policy.studyId),
    approvedLease(client, policy),
    client.service('list_compute_endpoints', { name: policy.endpointName }),
  ]);
  check(study.state === 'Executing', 'Study is not executing');
  const endpoint = endpoints.items.find(item => item.id === policy.endpointId);
  checkEndpoint(endpoint, policy);
  check(lease.state === 'Allocated' && lease.allocationReceiptRef && lease.requestId === digest(policy) &&
    policy.expiresAt * 1000 > now() && policy.expiresAt * 1000 <= Date.parse(lease.expiresAt),
  'Missing matching allocated lease');
  return { attemptId: policy.attemptId, leaseId: lease.leaseId, endpointId: endpoint.id, registryMatched: true };
}

// A historical readback can outlive the worker. Inventory evidence must additionally match the current pilot.
export async function readback(client, directory, artifactId, trainingTarget) {
  const policy = JSON.parse(await readFile(join(directory, 'admission.json')));
  validatePolicy(policy);
  if (trainingTarget) {
    check(policy.op === 'train' && policy.studyId === trainingTarget.studyId, 'Training target mismatch');
    checkEndpoint(trainingTarget.endpoint, policy);
  }
  const receipt = JSON.parse(await readFile(join(directory, 'receipt.json')));
  const { input } = policy;
  check(['studyId', 'planVersionId', 'leaseId', 'attemptId'].every(key => policy[key] && receipt[key] === policy[key]) &&
    receipt.evolveJobId === input.evolveJobId && receipt.trainingRunId === (input.trainingRunId ?? null),
  'Attempt receipt mismatch');
  const { lease, codeDigest } = await approvedLease(client, policy, Boolean(trainingTarget));
  check(lease.studyRef === policy.studyId && lease.requestId === digest(policy) && lease.allocationReceiptRef &&
    ['Allocated', 'Releasing', 'Released', 'Reconciled'].includes(lease.state), 'Unbound attempt receipt');
  const invocation = await inspectInvocation(client, receipt.invocationId);
  check(Date.parse(invocation.completedAt) <= policy.expiresAt * 1000 &&
    policy.expiresAt * 1000 <= Date.parse(lease.expiresAt), 'Invocation outside the approved window');
  check(invocation.endpointId === policy.endpointId && invocation.endpointRid === policy.endpointRid &&
    invocation.endpointConfigDigest === policy.endpointConfigDigest && invocation.idempotencyKey === policy.idempotencyKey &&
    invocation.inputDigest === digest(input) && invocation.outputDigest === digest(receipt.result),
  'Invocation differs from the admitted attempt');
  const { result } = invocation;
  const train = policy.op === 'train';
  const expected = train ? result.artifactDigest : policy.modelDigest;
  const { model, training } = await verifiedModel(client, artifactId, expected);
  if (train) {
    check(training.invocationId === invocation.id && training.id === input.trainingRunId &&
      training.datasetSnapshotDigest === policy.snapshotDigest && result.datasetSnapshotDigest === policy.snapshotDigest &&
      training.modelName === input.modelName && training.targetVersion === input.targetVersion &&
      training.computeEndpointName === policy.endpointName && digest(training.hyperparameters) === digest(input.hyperparameters) &&
      result.artifactUri === model.artifactUri && result.trainingCostUsd === policy.costUsd, 'Training provenance mismatch');
  } else {
    check(artifactId === input.modelArtifactId && (input.isBaseline === true || training.id === input.trainingRunId) &&
      result.modelArtifactDigest === expected && result.holdoutSnapshotDigest === policy.snapshotDigest &&
      Number.isFinite(result.metrics?.meanNetBps) && Number.isSafeInteger(result.sampleCount) &&
      result.sampleCount >= input.minSamples && result.evalCostUsd === policy.costUsd, 'Development result mismatch');
  }
  const bytes = await readFile(join(directory, train ? expected : 'model.json'));
  check(sha(bytes) === expected, 'Model bytes differ from registered digest');
  return { studyId: policy.studyId, planVersionId: policy.planVersionId, leaseId: policy.leaseId,
    codeDigest, inputDigest: invocation.inputDigest,
    modelName: model.modelName, modelVersion: model.modelVersion, datasetSnapshotDigest: policy.snapshotDigest,
    attemptId: policy.attemptId, invocationId: invocation.id, outputDigest: invocation.outputDigest,
    artifactId, artifactDigest: expected, trainingRunId: training.id, operation: policy.op };
}

export async function serve(client, directory, port, token, onListening) {
  check(Number.isInteger(port) && port >= 0 && port <= 65535 && token?.length >= 32, 'Invalid listener settings');
  const policyPath = join(directory, 'admission.json');
  const bytes = await readFile(policyPath);
  const policy = JSON.parse(bytes);
  const matched = await checkRegistry(client, policy);
  const worker = fileURLToPath(new URL('./evolve_endpoint.py', import.meta.url));
  const child = spawn('python3', ['-I', worker, directory, '--managed', '--port', String(port)], {
    env: { PATH: process.env.PATH, MONDAY_ENDPOINT_TOKEN: token },
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  const stopped = once(child, 'exit');
  const stop = () => child.kill();
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
  const timer = setTimeout(stop, Math.min(2147483647, Math.max(1, policy.expiresAt * 1000 - Date.now())));
  child.stdin.on('error', stop);
  try {
    let listening = false;
    for await (const line of createInterface({ input: child.stdout })) {
      if (!listening) {
        check(Number(line) > 0 && (!port || Number(line) === port), 'Unexpected endpoint port');
        listening = true;
        onListening({ ...matched, port: Number(line) }, stop);
        continue;
      }
      try {
        check(line === sha(bytes) && sha(await readFile(policyPath)) === line, 'Admission changed');
        await checkRegistry(client, policy);
        child.stdin.write('matched\n');
      } catch {
        child.stdin.write('denied\n');
      }
    }
    const [code] = await stopped;
    check(listening && (code === 0 || child.killed), 'Endpoint stopped unexpectedly');
  } finally {
    clearTimeout(timer);
    process.off('SIGINT', stop);
    process.off('SIGTERM', stop);
    if (child.exitCode === null && child.signalCode === null) stop();
  }
}

if (process.argv[1] && existsSync(process.argv[1]) && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [mode, target, artifactId] = process.argv.slice(2);
  try {
    const client = unifiedClient({
      baseUrl: process.env.FOUNDRY_URL || 'http://127.0.0.1:4780',
      token: readBearerToken({ tokenFile: process.env.FOUNDRY_RESEARCH_TOKEN_FILE ||
        join(homedir(), '.config/monday/foundry-research.token') }),
      organization: 'monday', ontology: 'MondayV2',
    });
    let result;
    if (mode === 'serve' && target && artifactId) {
      await serve(client, target, Number(artifactId), process.env.MONDAY_ENDPOINT_TOKEN,
        info => console.log(JSON.stringify(info)));
    } else if (mode === 'check' && target) result = await checkRegistry(client, JSON.parse(await readFile(join(target, 'admission.json'))));
    else if (mode === 'readback' && target && artifactId) result = await readback(client, target, artifactId);
    else if (mode === 'scoring' && target && artifactId) result = await inspectScoring(client, target, artifactId);
    else throw new Error('Expected serve DIR PORT, check DIR, readback DIR ARTIFACT_ID or scoring INVOCATION_ID ARTIFACT_ID');
    if (result) console.log(JSON.stringify(result));
  } catch (error) {
    console.error(error.constructor === Error ? error.message : 'Registry verification unavailable');
    process.exitCode = 1;
  }
}
