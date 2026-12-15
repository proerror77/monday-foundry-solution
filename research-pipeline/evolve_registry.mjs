// Controller-side Registry checks. Only MDN Agents submits compute invocations.
import { isDeepStrictEqual } from 'node:util';
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { existsSync, realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { validateComputeJsonSchema } from '@mdn-foundry/engine/packages/runtime/compute-registry.js';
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

// Foundry reports opaque references. Preserve each identifier exactly as received.
function budgetReferences({ budgetReservationId = null, ledgerEntryId = null }) {
  const ids = [budgetReservationId, ledgerEntryId].filter(id => id !== null);
  check(ids.every(id => typeof id === 'string' && id.length > 0 && id.length <= 200 &&
    id.trim() === id && !/\p{Cc}/u.test(id)), 'Invalid invocation budget references');
  return { status: ['missing', 'partial', 'both_reported'][ids.length], budgetReservationId, ledgerEntryId };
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
    budgetReferences: budgetReferences(record),
  };
}

function validatePolicy(policy) {
  const { input, op } = policy;
  check(input?.op === op && ['train', 'evaluate_holdout'].includes(op), 'Unsupported operation');
  if (policy.executionMode === 'async_callback') {
    check(policy.backend === 'colab' && policy.gpu === 'T4' && typeof policy.poolRef === 'string' &&
      policy.poolRef.startsWith('colab:') && policy.poolRef.endsWith(':T4') && Number.isInteger(policy.timeoutSeconds) &&
      policy.timeoutSeconds >= 120 && policy.timeoutSeconds <= 3600 &&
      isDigest(policy.workerDigest) && isDigest(policy.transportDigest), 'Invalid Colab admission');
    check(!('workerMode' in input || 'probe' in input || 'verification' in input) &&
      (op === 'train' ? !('holdoutSplitName' in input) : !('trainingSplitName' in input)), 'Invalid research role');
  } else {
    check((policy.executionMode ?? 'sync') === 'sync' && !policy.backend, 'Unsupported compute transport');
  }
  check(policy.endpointId && policy.endpointRid && policy.endpointName && policy.datasetVersionId &&
    Number.isFinite(policy.costUsd) && policy.costUsd >= 0 && Number.isFinite(policy.expiresAt),
  'Missing endpoint, snapshot or cost');
  check(policy.attemptId && policy.idempotencyKey && isDigest(policy.snapshotDigest) &&
    isDigest(policy.release) && isDigest(policy.endpointConfigDigest), 'Incomplete attempt identity');
  if ('evolveJobId' in input || 'roundNumber' in input) {
    check(typeof input.evolveJobId === 'string' && input.evolveJobId.trim() &&
      (op === 'evaluate_holdout' && input.isBaseline === true ? !('roundNumber' in input) :
        Number.isSafeInteger(input.roundNumber) && input.roundNumber > 0), 'Invalid native round correlation');
  }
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
const asyncRoles = {
  training: {
    input: ['op', 'trainingRunId', 'datasetSnapshotDigest', 'trainingSplitName', 'hyperparameters'],
    output: ['artifactDigest', 'artifactUri', 'trainingCostUsd', 'datasetSnapshotDigest'],
  },
  evaluation: {
    input: ['op', 'modelArtifactDigest', 'holdoutSnapshotDigest', 'holdoutSplitName', 'minSamples'],
    output: ['modelArtifactDigest', 'holdoutSnapshotDigest', 'sampleCount', 'metrics', 'evalCostUsd'],
  },
};

function matchesSchema(schema, keys) {
  return schema?.type === 'object' && Object.keys(schema).length === 2 && Array.isArray(schema.required) &&
    schema.required.length === keys.length && keys.every(key => schema.required.includes(key));
}

export function endpointIssue(endpoint, role) {
  if (endpoint.ontology !== 'MondayV2' || !endpoint.secretRef) return 'incompatible_adapter';
  if (endpoint.executionMode === 'async_callback') {
    const contract = asyncRoles[role];
    if (!contract || endpoint.kind !== 'gpu_compute' || !matchesSchema(endpoint.inputSchema, contract.input) ||
        !matchesSchema(endpoint.outputSchema, contract.output)) return 'incompatible_adapter';
  } else if (endpoint.executionMode !== 'sync') return 'incompatible_adapter';
  if (endpoint.activeModelBinding !== null || !Array.isArray(endpoint.boundFunctions) || endpoint.boundFunctions.length) {
    return 'requires_unbound_endpoint';
  }
  return null;
}

function checkEndpoint(endpoint, policy) {
  const kinds = policy.op === 'train' ? ['optimizer', 'gpu_compute'] : ['optimizer', 'gpu_compute', 'ml_model'];
  check(endpoint && endpoint.id === policy.endpointId && endpoint.rid === policy.endpointRid &&
    endpoint.name === policy.endpointName && endpoint.status === 'active' && kinds.includes(endpoint.kind) &&
    endpoint.executionMode === (policy.executionMode ?? 'sync') &&
    !endpointIssue(endpoint, policy.op === 'train' ? 'training' : 'evaluation') && endpoint.configDigest === policy.endpointConfigDigest, 'Registry endpoint mismatch');
}

async function approvedLease(client, policy, currentWorker = true) {
  const asyncMode = policy.executionMode === 'async_callback';
  const [plan, lease, snapshot, worker, transport] = await Promise.all([
    lookup(client, 'ResearchPlanVersion', 'planVersionId', policy.planVersionId),
    lookup(client, 'ComputeLease', 'leaseId', policy.leaseId),
    lookup(client, 'DatasetVersion', 'snapshotId', policy.datasetVersionId),
    currentWorker ? readFile(new URL('./evolve_endpoint.py', import.meta.url)) : null,
    currentWorker && asyncMode ? readFile(new URL('./evolve_colab.py', import.meta.url)) : null,
  ]);
  if (asyncMode) {
    const { workerDigest, transportDigest } = policy;
    check(lease.poolRef === policy.poolRef && plan.codeDigest === digest({ workerDigest, transportDigest }) &&
      (!currentWorker || (workerDigest === sha(worker) && transportDigest === sha(transport))),
    'Colab pool or worker identity mismatch');
    const allocation = await lookup(client, 'ExecutionReceipt', 'receiptId', lease.allocationReceiptRef);
    const sessionName = lease.externalLeaseId;
    const { leaseId, poolRef } = lease;
    const { planVersionId, codeDigest } = plan;
    const { observedAt } = allocation;
    check(typeof sessionName === 'string' && /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(sessionName) &&
      allocation.externalId === sessionName && allocation.providerRef === 'colab' &&
      allocation.verifiedSource === 'colab-cli:adc' && allocation.operationId === 'AllocateCompute' &&
      allocation.status === 'allocated' && Date.parse(observedAt) <= policy.expiresAt * 1000 &&
      allocation.payloadDigest === sha(JSON.stringify({ leaseId, planVersionId, codeDigest, sessionName, poolRef, observedAt })),
    'Missing or mismatched Colab allocation receipt');
  }
  check(policy.studyId && plan.studyRef === policy.studyId && plan.approvalState === 'approved' &&
    plan.proposedBy && plan.approvedBy && plan.proposedBy !== plan.approvedBy && isDigest(plan.codeDigest) &&
    (!currentWorker || asyncMode || plan.codeDigest === sha(worker)),
  'Independent plan approval or worker identity missing');
  // Old native receipts predate trainingStages. They can be read but never authorize a new attempt.
  if (currentWorker || policy.trainingStages !== undefined || !policy.input.evolveJobId) {
    const stages = policy.trainingStages;
    check(Array.isArray(stages) && stages.length && stages.every(s => typeof s === 'string' && s.trim()) &&
      typeof plan.dependencies === 'string' && isDeepStrictEqual(JSON.parse(plan.dependencies)?.trainingStages, stages),
    'Training stages differ from approved plan');
  }
  check(Array.isArray(plan.datasetVersionRefs) && plan.datasetVersionRefs.includes(snapshot.snapshotId) &&
    snapshot.hash === policy.snapshotDigest, 'Snapshot outside approved plan');
  check(lease.studyRef === policy.studyId && plan.budgetRef && lease.budgetRef === plan.budgetRef,
    'Lease outside approved study budget');
  return { lease, codeDigest: plan.codeDigest };
}

export async function checkRegistry(client, policy, now = Date.now) {
  return (await admission(client, policy, now)).matched;
}

async function admission(client, policy, now = Date.now) {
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
  const matched = { attemptId: policy.attemptId, leaseId: lease.leaseId, endpointId: endpoint.id, registryMatched: true };
  return { matched, session: lease.externalLeaseId, outputSchema: endpoint.outputSchema };
}

// A historical readback can outlive the worker. Inventory evidence must additionally match the current pilot.
export async function readback(client, directory, artifactId, trainingTarget) {
  return (await readbackAttempt(client, directory, artifactId, trainingTarget)).proof;
}

// Round verification must use the admission bytes checked against the lease and invocation.
export async function readbackAttempt(client, directory, artifactId, trainingTarget) {
  const policy = JSON.parse(await readFile(join(directory, 'admission.json')));
  validatePolicy(policy);
  if (trainingTarget) {
    check(policy.op === 'train' && policy.studyId === trainingTarget.studyId, 'Training target mismatch');
    checkEndpoint(trainingTarget.endpoint, policy);
  }
  const receipt = JSON.parse(await readFile(join(directory, 'receipt.json')));
  const { input } = policy;
  check(['studyId', 'planVersionId', 'leaseId', 'attemptId'].every(key => policy[key] && receipt[key] === policy[key]) &&
    isDeepStrictEqual(receipt.trainingStages, policy.trainingStages) &&
    (receipt.evolveJobId ?? null) === (input.evolveJobId ?? null) && receipt.trainingRunId === (input.trainingRunId ?? null),
  'Attempt receipt mismatch');
  const { lease, codeDigest } = await approvedLease(client, policy, Boolean(trainingTarget));
  check(lease.studyRef === policy.studyId && lease.requestId === digest(policy) && lease.allocationReceiptRef &&
    ['Allocated', 'Releasing', 'Released', 'Reconciled'].includes(lease.state), 'Unbound attempt receipt');
  const invocation = await inspectInvocation(client, receipt.invocationId);
  check(Date.parse(invocation.completedAt) <= policy.expiresAt * 1000 &&
    policy.expiresAt * 1000 <= Date.parse(lease.expiresAt), 'Invocation outside the approved window');
  if (policy.executionMode === 'async_callback') {
    checkAsyncIdentity(invocation, policy, receipt.invocationId);
    check(invocation.externalJobId === jobId(receipt.invocationId), 'Unexpected callback job');
    const staged = JSON.parse(await readFile(join(directory, 'colab', 'session.json')));
    check(staged.session === lease.externalLeaseId && staged.invocationId === invocation.id &&
      isDigest(staged.inputDigest), 'Colab session differs from admitted lease');
  }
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
  const proof = { studyId: policy.studyId, planVersionId: policy.planVersionId, leaseId: policy.leaseId,
    codeDigest, inputDigest: invocation.inputDigest,
    modelName: model.modelName, modelVersion: model.modelVersion, datasetSnapshotDigest: policy.snapshotDigest,
    attemptId: policy.attemptId, invocationId: invocation.id, outputDigest: invocation.outputDigest,
    artifactId, artifactDigest: expected, trainingRunId: training.id, operation: policy.op };
  // Keep optional Registry metadata outside the immutable research receipt.
  return { policy, proof, budgetReferences: budgetReferences(invocation) };
}

const jobId = invocationId => 'monday:' + invocationId;

function checkAsyncIdentity(record, policy, invocationId) {
  check(record.ontology === 'MondayV2' && record.id === invocationId && record.invocationId === invocationId &&
    record.functionName === null && record.modelBindingId === null && record.modelArtifactDigest === null &&
    record.endpointId === policy.endpointId && record.endpointRid === policy.endpointRid &&
    record.endpointConfigDigest === policy.endpointConfigDigest && record.inputDigest === digest(policy.input) &&
    record.idempotencyKey === policy.idempotencyKey, 'Unexpected asynchronous invocation');
}

async function asyncInvocation(client, policy, invocationId, queued) {
  // The HTTP acknowledgement precedes the Registry transaction that stores its job ID.
  for (const wait of [0, 50, 100, 200, 400, 800, 1600]) {
    if (wait) await delay(wait);
    const record = await client.service('get_compute_invocation', { invocationId });
    checkAsyncIdentity(record, policy, invocationId);
    if (!queued) {
      check(record.status === 'pending' && record.externalJobId === null, 'Invocation already claimed');
      return;
    }
    if (record.status === 'pending') continue;
    check(['queued', 'running'].includes(record.status) && record.externalJobId === jobId(invocationId),
      'Missing matching queued invocation');
    return;
  }
  throw new Error('Unconfirmed queue acknowledgement');
}

async function complete(client, writer, policy, invocationId, result) {
  const externalJobId = jobId(invocationId);
  const status = result ? 'succeeded' : 'failed';
  const payload = { invocationId, status, externalJobId, callbackId: externalJobId,
    ...(result ? { result } : { error: 'Admitted research attempt failed' }) };
  try {
    await writer.service('complete_compute_invocation', payload);
  } catch {
    // A lost response may have committed. Reconcile via a different reader without redispatch.
  }
  const record = await client.service('get_compute_invocation', { invocationId });
  checkAsyncIdentity(record, policy, invocationId);
  check(record.externalJobId === externalJobId && record.status === status && record.completedAt &&
    (result ? Date.parse(record.completedAt) <= policy.expiresAt * 1000 &&
      record.outputDigest === digest(result) && digest(record.result) === record.outputDigest :
      record.error === payload.error), 'Unconfirmed compute callback');
}

export async function serve(client, directory, port, token, onListening, writer) {
  check(Number.isInteger(port) && port >= 0 && port <= 65535 && token?.length >= 32, 'Invalid listener settings');
  const policyPath = join(directory, 'admission.json');
  const bytes = await readFile(policyPath);
  const policy = JSON.parse(bytes);
  const asyncMode = policy.executionMode === 'async_callback';
  check(!asyncMode || typeof writer?.service === 'function', 'Missing compute callback writer');
  const { matched, session } = await admission(client, policy);
  const worker = fileURLToPath(new URL('./evolve_endpoint.py', import.meta.url));
  const child = spawn('python3', ['-I', worker, directory, '--managed', '--port', String(port)], {
    env: { PATH: process.env.PATH, ...(asyncMode ? { HOME: homedir() } : {}), MONDAY_ENDPOINT_TOKEN: token },
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  const stopped = once(child, 'exit');
  let active, stopping = false;
  const stop = () => {
    stopping = true;
    // Let the bounded transport finish. The lease owner controls provider cleanup.
    if (!active) child.kill();
  };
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
      const { event, hash, invocationId, result: output } = JSON.parse(line);
      if (asyncMode && ['succeeded', 'failed'].includes(event)) {
        check(active && active === invocationId, 'Callback without admitted work');
        await asyncInvocation(client, policy, invocationId, true);
        let result;
        if (event === 'succeeded' && !stopping) {
          try {
            const receipt = JSON.parse(await readFile(join(directory, 'receipt.json')));
            check(receipt.invocationId === invocationId && receipt.attemptId === policy.attemptId &&
              digest(receipt.result) === digest(output) && sha(await readFile(policyPath)) === sha(bytes), 'Changed attempt');
            const current = await admission(client, policy);
            check(current.session === session, 'Colab session changed');
            validateComputeJsonSchema(current.outputSchema, receipt.result, 'output');
            if (!stopping && Date.now() < policy.expiresAt * 1000) result = receipt.result;
          } catch { /* A revoked attempt can only fail. */ }
        }
        await complete(client, writer, policy, invocationId, result);
        active = undefined;
        child.stdin.end('matched\n');
        check(result, 'Asynchronous research attempt failed');
        continue;
      }
      try {
        check(!stopping && hash === sha(bytes) && sha(await readFile(policyPath)) === hash, 'Admission changed');
        if (asyncMode) {
          if (event === 'publish') {
            check(active && active === invocationId, 'Unadmitted publication');
          } else {
            check(!active && ['admit', 'dispatch'].includes(event), 'Duplicate dispatch');
            await asyncInvocation(client, policy, invocationId, event === 'dispatch');
            if (event === 'dispatch') active = invocationId;
            check(policy.expiresAt * 1000 - Date.now() > 90000, 'Insufficient cleanup time');
          }
        }
        const current = await admission(client, policy);
        check(!stopping && (!asyncMode || current.session === session), 'Controller stopping or session changed');
        child.stdin.write(event === 'dispatch' ? JSON.stringify({ session }) + '\n' : 'matched\n');
      } catch {
        child.stdin.write('denied\n');
        if (asyncMode && event === 'dispatch' && !active) throw new Error('Asynchronous dispatch not confirmed');
      }
    }
    check(!active, 'Missing compute callback');
    const [code] = await stopped;
    check(listening && (code === 0 || child.killed), 'Endpoint stopped unexpectedly');
  } finally {
    clearTimeout(timer);
    process.off('SIGINT', stop);
    process.off('SIGTERM', stop);
    if (child.exitCode === null && child.signalCode === null) child.kill();
  }
}

if (process.argv[1] && existsSync(process.argv[1]) && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [mode, target, artifactId] = process.argv.slice(2);
  try {
    const connect = (tokenFile, callback = false) => unifiedClient({
      baseUrl: process.env.FOUNDRY_URL || 'http://127.0.0.1:4780',
      token: readBearerToken({ tokenFile }), organization: 'monday', ontology: 'MondayV2',
      fetchImpl: (url, init) => {
        const response = fetch(url, { ...init, signal: AbortSignal.timeout(10000) });
        // The shared client retries rejected fetches. Reconcile an ambiguous write by reading its ID.
        return callback ? response.catch(() => Response.json({}, { status: 503 })) : response;
      },
    });
    const client = connect(process.env.FOUNDRY_RESEARCH_TOKEN_FILE ||
      join(homedir(), '.config/monday/foundry-research.token'));
    let result;
    if (mode === 'serve' && target && artifactId) {
      const policy = JSON.parse(await readFile(join(target, 'admission.json')));
      const writer = policy.executionMode === 'async_callback' ? connect(process.env.FOUNDRY_CALLBACK_TOKEN_FILE, true) : null;
      await serve(client, target, Number(artifactId), process.env.MONDAY_ENDPOINT_TOKEN,
        info => console.log(JSON.stringify(info)), writer);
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
