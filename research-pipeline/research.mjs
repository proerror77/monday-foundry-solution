#!/usr/bin/env node
// One receipt shape. Agents owns native invocation submission. The direct adapter owns only Colab receipts.
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, realpathSync } from 'node:fs';
import { mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { readBearerToken, unifiedClient } from '../solution-v2/integrations/foundry-target.mjs';
import { checkInferenceHealth, checkInferenceRelease, inferenceMain, inferenceSpec, matchesInference } from './inference.mjs';
import { inventoryMain } from '../scripts/check-evolve-compute.mjs';
import { readAgents, verifyExecutionServer } from './agents_reader.mjs';
import { lookup, readback, readbackAttempt, verifiedModel } from './evolve_registry.mjs';
import { check, colabOutputs, outputPlan, sha } from './research_outputs.mjs';
import { canonical } from '@mdn-foundry/engine/packages/core/identity.js';
import { workflowEvidence } from './workflow_evidence.mjs';
import { proposeTraining, singleFetch, zeroFitTraining } from './research_proposal.mjs';

const schema = 'monday.research.readback.v1';
const hash = data => sha(JSON.stringify(data));
const here = fileURLToPath(new URL('.', import.meta.url));

export async function nativeProof(reader, directory, artifactId) {
  const { studyId, planVersionId, leaseId, attemptId, invocationId, outputDigest, operation,
    codeDigest, inputDigest, datasetSnapshotDigest, ...model } = await readback(reader, directory, artifactId);
  return { schema, provider: 'foundry', operation, studyId, planVersionId, leaseId, codeDigest, inputDigest,
    attemptId, invocationId, datasetSnapshotDigest, outputDigest, models: [model] };
}

function uuid(value) {
  return typeof value === 'string' && /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(value);
}

// GET returns the job fields and rounds in one document. Completion does not imply selection.
export async function verifyRound(client, { teamId, serverId, jobId, roundNumber, trainDir, developmentDir },
  reader = readAgents) {
  check([teamId, serverId, jobId].every(uuid) && Number.isSafeInteger(roundNumber) && roundNumber > 0,
    'Invalid Evolve round identity');
  verifyExecutionServer(reader, teamId, serverId, client.base);
  const job = reader('/api/evolve/jobs/' + jobId);
  check(job?.id === jobId && job.team_id === teamId && job.foundry_mcp_server_id === serverId &&
    job.target_kind === 'compute_ml' && uuid(job.tenant_id) && Array.isArray(job.rounds), 'Evolve job mismatch');
  const endpoints = [job.training_compute_endpoint_id, job.holdout_eval_compute_endpoint_id,
    job.inference_compute_endpoint_id];
  check(endpoints.every(uuid) && new Set(endpoints).size === endpoints.length, 'Distinct Evolve endpoints required');
  const matches = job.rounds.filter(r => r.round_number === roundNumber);
  const [round] = matches;
  check(matches.length === 1 && uuid(round.id) && round.job_id === jobId && round.tenant_id === job.tenant_id &&
    round.round_state === 'completed' && Number.isFinite(Date.parse(round.completed_at)) &&
    uuid(round.training_invocation_id) && uuid(round.holdout_invocation_id) &&
    round.training_invocation_id !== round.holdout_invocation_id, 'Missing or ambiguous completed round');
  const artifactId = round.model_artifact_id;
  check(typeof artifactId === 'string' && artifactId && artifactId !== job.baseline_model_artifact_id &&
    round.candidate_digest === 'sha256:' + round.model_artifact_digest, 'Missing challenger model');
  const config = job.holdout_dataset_config_json;
  check(config?.training_split_name === 'train' && config.holdout_split_name === 'inner_development' &&
    config.training_snapshot_digest !== config.holdout_snapshot_digest, 'Invalid development split');

  const [train, dev] = await Promise.all([trainDir, developmentDir].map(dir => readbackAttempt(client, dir, artifactId)));
  for (const { policy, proof } of [train, dev]) {
    check(policy.input.evolveJobId === jobId && policy.input.roundNumber === roundNumber &&
      policy.input.isBaseline === undefined && policy.input.trainingRunId === round.training_run_id &&
      proof.trainingRunId === round.training_run_id && proof.artifactDigest === round.model_artifact_digest,
    'Attempt does not match Evolve candidate');
  }
  const a = train.proof, b = dev.proof;
  check(a.operation === 'train' && train.policy.endpointId === job.training_compute_endpoint_id &&
    a.invocationId === round.training_invocation_id && train.policy.idempotencyKey === round.training_idempotency_key &&
    a.datasetSnapshotDigest === config.training_snapshot_digest &&
    isDeepStrictEqual(train.policy.input.hyperparameters, round.hyperparams_json), 'Evolve training mismatch');
  check(b.operation === 'evaluate_holdout' && dev.policy.endpointId === job.holdout_eval_compute_endpoint_id &&
    b.invocationId === round.holdout_invocation_id && b.datasetSnapshotDigest === config.holdout_snapshot_digest &&
    dev.policy.input.primaryMetric === config.primary_metric && dev.policy.input.minSamples === config.min_samples,
  'Evolve development mismatch');
  check(a.studyId === b.studyId && a.planVersionId === b.planVersionId && a.codeDigest === b.codeDigest &&
    a.modelName === b.modelName && a.modelVersion === b.modelVersion &&
    a.attemptId !== b.attemptId && a.leaseId !== b.leaseId && train.policy.endMs <= dev.policy.startMs,
  'Inconsistent research attempts');
  const budgetReferences = { training: train.budgetReferences, development: dev.budgetReferences };
  for (const field of ['budgetReservationId', 'ledgerEntryId']) {
    check(budgetReferences.training[field] === null || budgetReferences.training[field] !== budgetReferences.development[field],
      'Reused budget reference across Evolve attempts');
  }
  return { teamId, serverId, jobId, roundNumber, roundId: round.id, studyId: a.studyId, planVersionId: a.planVersionId,
    trainingInvocationId: a.invocationId, developmentInvocationId: b.invocationId,
    trainingRunId: a.trainingRunId, artifactId, artifactDigest: a.artifactDigest, budgetReferences };
}

async function verifyRelease(reader, outputs) {
  const { leaseId, studyId, planVersionId, datasetVersionId, datasetSnapshotDigest, codeDigest } = outputs;
  const [plan, snapshot, lease, allocation, release] = await Promise.all([
    lookup(reader, 'ResearchPlanVersion', 'planVersionId', planVersionId),
    lookup(reader, 'DatasetVersion', 'snapshotId', datasetVersionId),
    lookup(reader, 'ComputeLease', 'leaseId', leaseId),
    lookup(reader, 'ExecutionReceipt', 'receiptId', 'rcpt:alloc:' + leaseId),
    lookup(reader, 'ExecutionReceipt', 'receiptId', 'rcpt:rel:' + leaseId),
  ]);
  check(plan.studyRef === studyId && plan.codeDigest === codeDigest && plan.approvalState === 'approved' &&
    plan.proposedBy && plan.approvedBy && plan.proposedBy !== plan.approvedBy &&
    plan.datasetVersionRefs?.length === 1 && plan.datasetVersionRefs[0] === datasetVersionId &&
    snapshot.hash === datasetSnapshotDigest, 'Approved plan or snapshot mismatch');
  const sessionName = lease.externalLeaseId;
  check(['Released', 'Reconciled'].includes(lease.state) && sessionName && lease.studyRef === studyId &&
    lease.budgetRef && lease.budgetRef === plan.budgetRef && lease.allocationReceiptRef === allocation.receiptId &&
    lease.releaseReceiptRef === release.receiptId &&
    [allocation, release].every(r => r.providerRef === 'colab' && r.verifiedSource === 'colab-cli:adc' &&
      r.externalId === sessionName) && allocation.operationId === 'AllocateCompute' && allocation.status === 'allocated' &&
    release.operationId === 'ReleaseCompute' && release.status === 'released' &&
    Date.parse(allocation.observedAt) <= Date.parse(release.observedAt) &&
    Date.parse(release.observedAt) <= Date.parse(lease.expiresAt), 'Missing or mismatched Colab receipts');
  check(allocation.payloadDigest === hash({ leaseId, planVersionId, codeDigest, sessionName,
    poolRef: lease.poolRef, observedAt: allocation.observedAt }) &&
    release.payloadDigest === hash({ leaseId, sessionName, exitCode: 0, observedAt: release.observedAt,
      outputsDigest: hash(outputs) }), 'Colab receipts do not bind these outputs');
  return { startedAt: allocation.observedAt, completedAt: release.observedAt };
}

function assertTraining(run, spec) {
  check(run?.id && run.ontology === 'MondayV2' && run.modelName === spec.modelName &&
    run.targetVersion === spec.targetVersion && run.datasetSnapshotDigest === spec.datasetSnapshotDigest &&
    !run.invocationId && !run.computeEndpointName && isDeepStrictEqual(run.metadata, spec.metadata),
  'Model version already belongs to different training evidence');
}

async function register(writer, spec, artifact, times) {
  // TrainingRun registration is not idempotent. Resume from the exact attempt after an uncertain write.
  const { items } = await writer.service('list_training_runs', {
    modelName: spec.modelName, targetVersion: spec.targetVersion, limit: 2,
  });
  check(items.length <= 1, 'Ambiguous training version');
  const run = items[0] ?? await writer.service('register_training_run', {
    ...spec, status: 'running', startedAt: times.startedAt,
  });
  assertTraining(run, spec);
  if (run.status === 'running') {
    await writer.service('complete_training_run', {
      trainingRunId: run.id, status: 'succeeded', completedAt: times.completedAt,
    });
  }
  const terminal = await writer.service('get_training_run', { trainingRunId: run.id });
  assertTraining(terminal, spec);
  check(terminal.id === run.id && terminal.status === 'succeeded', 'Training run did not succeed');
  await writer.service('register_model_artifact', { ...artifact, trainingRunId: run.id });
  return run.id;
}

export async function colabProof(reader, dir, writer) {
  const outputs = await colabOutputs(dir);
  const times = await verifyRelease(reader, outputs);
  const { studyId, planVersionId, leaseId, datasetSnapshotDigest, reportDigest, codeDigest } = outputs;
  const models = [];
  for (const { family, modelName, modelVersion, artifactDigest, path } of outputs.models) {
    const metadata = { source: 'colab', family, studyId, planVersionId, leaseId, codeDigest, reportDigest,
      releaseReceiptRef: 'rcpt:rel:' + leaseId, path, auxiliary: outputs.auxiliary, outputsDigest: hash(outputs) };
    const spec = { modelName, targetVersion: modelVersion, datasetSnapshotDigest, metadata };
    const artifact = { modelName, modelVersion, artifactDigest, artifactKind: 'weights_bundle',
      artifactUri: pathToFileURL(realpathSync(join(dir, 'extracted/out', path))).href, metadata };
    const expected = writer && await register(writer, spec, artifact, times);
    const found = await reader.service('get_model_artifact', { modelName, modelVersion });
    const { training, model } = await verifiedModel(reader, found.id, artifactDigest);
    assertTraining(training, spec);
    check((!writer || training.id === expected) && model.artifactUri === artifact.artifactUri &&
      model.artifactKind === artifact.artifactKind && isDeepStrictEqual(model.metadata, metadata),
    'Artifact provenance mismatch');
    models.push({ modelName, modelVersion, family, trainingRunId: training.id, artifactId: model.id, artifactDigest });
  }
  return { schema, provider: 'colab', operation: models.length ? 'train' : 'diagnostic', studyId, planVersionId,
    leaseId, attemptId: leaseId, invocationId: null, datasetSnapshotDigest, outputDigest: hash(outputs), report: outputs.report, reportDigest, manifestDigest: outputs.manifestDigest, sourceFiles: outputs.sourceFiles, models };
}

function client(publish = false, fetchImpl = singleFetch) {
  const env = process.env;
  const tokenFile = publish ? env.FOUNDRY_REGISTRY_WRITER_TOKEN_FILE :
    env.FOUNDRY_RESEARCH_TOKEN_FILE || join(homedir(), '.config/monday/foundry-research.token');
  check(tokenFile, 'Explicit FOUNDRY_REGISTRY_WRITER_TOKEN_FILE required for publication');
  return unifiedClient({ baseUrl: env.FOUNDRY_URL || 'http://127.0.0.1:4780', fetchImpl,
    token: readBearerToken({ tokenFile }) });
}

export async function inferenceCommand(mode, reader, writer, env = process.env) {
  const release = env.MONDAY_ONTOLOGY_RELEASE;
  check(['register', 'serve', 'probe'].includes(mode) && /^[a-f0-9]{64}$/.test(release), 'Invalid inference mode or release');
  const port = Number(env.MONDAY_INFERENCE_PORT);
  const spec = inferenceSpec(port);
  const owner = await checkInferenceRelease(reader, release);
  async function lookupEndpoint(client) {
    const { items } = await client.service('list_compute_endpoints', { name: spec.name, limit: 2 });
    check(Array.isArray(items) && items.length <= 1, 'Ambiguous inference registration');
    if (!items.length) return null;
    const [ep] = items;
    check(ep.owner === owner && matchesInference(ep, port), 'Inference endpoint drift');
    return { id: ep.id, rid: ep.rid, configDigest: ep.configDigest, release };
  }

  let identity = await lookupEndpoint(reader);
  if (mode === 'register') {
    // Registration is an upsert. Never overwrite an existing endpoint or retry a lost write.
    check(writer && await checkInferenceRelease(writer, release) === owner, 'Inference writer scope mismatch');
    check(isDeepStrictEqual(await lookupEndpoint(writer), identity), 'Inconsistent inference registration');
    if (!identity) {
      let saved;
      try {
        saved = await writer.service('register_compute_endpoint', spec);
      } catch {
        // Only the independent Registry read below can confirm an ambiguous write.
      }
      identity = await lookupEndpoint(reader);
      check(identity && (!saved || (saved.id === identity.id && saved.configDigest === identity.configDigest)),
        'Inference registration not confirmed');
    }
  } else {
    check(identity && identity.id === env.MONDAY_RESEARCH_INFERENCE_ENDPOINT_ID &&
      identity.rid === env.MONDAY_INFERENCE_ENDPOINT_RID, 'Inference endpoint identity mismatch');
    if (mode === 'probe') {
      const probe = await reader.service('probe_compute_endpoint', { endpointId: identity.id });
      check(probe.endpointId === identity.id && probe.endpointRid === identity.rid &&
        probe.healthUrl === spec.healthUrl && probe.healthy === true && probe.reachable === true &&
        probe.digestParity === 'unbound' && probe.activeBindingId === null &&
        probe.expectedArtifactDigest === null && probe.reportedArtifactDigest === null,
      'Unhealthy or bound inference endpoint');
      await checkInferenceHealth(probe.responseBody, port, identity, env.MONDAY_INFERENCE_TOKEN_FILE);
      check(isDeepStrictEqual(await lookupEndpoint(reader), identity), 'Inference endpoint changed during probe');
    }
  }
  check(await checkInferenceRelease(reader, release) === owner, 'Inference scope changed');
  return mode === 'probe' ? { ...identity, healthy: true, digestParity: 'unbound' } : identity;
}

async function main([mode, ...args]) {
  if (mode === 'workflow') {
    check(args[0] === 'evidence' && args.length === 2, 'Expected workflow evidence ZERO_FIT.json');
    process.stdout.write(canonical(await workflowEvidence(client(false, (url, init) => singleFetch(url, init, 180000)), args[1])));
    return;
  }
  if (mode === 'training' && args[0] === 'zero-fit') {
    check(args.length === 2, 'Expected training zero-fit PLAN.json');
    process.stdout.write(canonical(await zeroFitTraining(client(), args[1])));
    return;
  }
  if (mode === 'training' && args[0] === 'propose') {
    check(args.length === 2, 'Expected training propose PLAN.json');
    console.log(JSON.stringify(await proposeTraining(client(), args[1])));
    return;
  }
  if (mode === 'inference') {
    check(args.length === 1, 'Expected inference register, serve or probe');
    const [action] = args;
    const identity = await inferenceCommand(action, client(), action === 'register' ? client(true) : undefined);
    if (action === 'serve') return inferenceMain();
    console.log(JSON.stringify(identity));
    return;
  }
  if (mode === 'inventory') return inventoryMain(args);
  if (mode === 'round') {
    const [teamId, serverId, jobId, number, trainDir, developmentDir] = args;
    check(args.length === 6 && /^[1-9][0-9]*$/.test(number),
      'Expected round TEAM_ID SERVER_ID JOB_ID ROUND_NUMBER TRAIN_DIR DEVELOPMENT_DIR');
    const proof = await verifyRound(client(), { teamId, serverId, jobId, roundNumber: Number(number), trainDir, developmentDir });
    console.log(JSON.stringify(proof));
    return;
  }
  if (mode === 'validate' && args.length === 1) {
    console.log(outputPlan(JSON.parse(await readFile(args[0]))).models.length);
    return;
  }
  const adapters = {
    colab: ['bash', 'run_pipeline.sh'], training: [process.execPath, 'evolve_registry.mjs'],
    propose: [process.execPath, 'foundry_pre_run_gate.mjs', 'propose'],
    request: [process.execPath, 'foundry_pre_run_gate.mjs', 'request'],
  };
  if (Object.hasOwn(adapters, mode)) {
    const [cmd, file, ...prefix] = adapters[mode];
    const child = spawn(cmd, [join(here, file), ...prefix, ...args], { stdio: 'inherit' });
    for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) process.once(signal, () => child.kill(signal));
    const [code] = await once(child, 'exit');
    process.exitCode = code ?? 1;
    return;
  }
  if (mode === 'verify' && args.length === 1) {
    const dir = args[0];
    const saved = JSON.parse(await readFile(join(dir, 'registry-readback.json')));
    const proof = existsSync(join(dir, 'admission.json')) ?
      await nativeProof(client(), dir, saved.models[0].artifactId) : await colabProof(client(), dir);
    check(isDeepStrictEqual(proof, saved), 'Registry readback changed');
    console.log(JSON.stringify(proof));
    return;
  }
  const [dir, artifactId] = args;
  check((mode === 'publish' && args.length === 1) ||
    (mode === 'readback' && [1, 2].includes(args.length)), 'Expected inference, inventory, round, propose, request, colab, workflow, training, publish DIR or readback DIR [ARTIFACT_ID]');
  const reader = client();
  let proof;
  if (mode === 'publish') {
    const lock = join(dir, '.registry-lock');
    await mkdir(lock);
    try {
      proof = await colabProof(reader, dir, client(true));
    } finally {
      await rm(lock, { recursive: true });
    }
  } else {
    proof = artifactId ? await nativeProof(reader, dir, artifactId) : await colabProof(reader, dir);
  }
  const content = JSON.stringify(proof) + '\n';
  const path = join(dir, 'registry-readback.json');
  try {
    await writeFile(path, content, { flag: 'wx', mode: 0o600 });
  } catch (error) {
    if (error.code !== 'EEXIST' || await readFile(path, 'utf8') !== content) throw error;
  }
  process.stdout.write(content);
}

if (process.argv[1] && existsSync(process.argv[1]) && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main(process.argv.slice(2)).catch(error => {
    console.error(error.constructor === Error ? error.message : 'Research readback unavailable');
    process.exitCode = 1;
  });
}
