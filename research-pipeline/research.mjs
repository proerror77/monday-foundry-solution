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
import { lookup, readback, verifiedModel } from './evolve_registry.mjs';
import { check, colabOutputs, outputPlan, sha } from './research_outputs.mjs';

const schema = 'monday.research.readback.v1';
const hash = data => sha(JSON.stringify(data));
const here = fileURLToPath(new URL('.', import.meta.url));

export async function nativeProof(reader, directory, artifactId) {
  const { studyId, planVersionId, leaseId, attemptId, invocationId, outputDigest, operation,
    datasetSnapshotDigest, ...model } = await readback(reader, directory, artifactId);
  const plan = await lookup(reader, 'ResearchPlanVersion', 'planVersionId', planVersionId);
  check(plan.studyRef === studyId && plan.approvalState === 'approved' && plan.approvedBy && plan.proposedBy &&
    plan.approvedBy !== plan.proposedBy && /^[a-f0-9]{64}$/.test(plan.codeDigest), 'Invalid native research plan');
  return { schema, provider: 'foundry', operation, studyId, planVersionId, leaseId, codeDigest: plan.codeDigest,
    attemptId, invocationId, datasetSnapshotDigest, outputDigest, models: [model] };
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
    leaseId, attemptId: leaseId, invocationId: null, datasetSnapshotDigest, outputDigest: hash(outputs), report: outputs.report, reportDigest, manifestDigest: outputs.manifestDigest, models };
}

function client(publish = false) {
  const env = process.env;
  const tokenFile = publish ? env.FOUNDRY_REGISTRY_WRITER_TOKEN_FILE :
    env.FOUNDRY_RESEARCH_TOKEN_FILE || join(homedir(), '.config/monday/foundry-research.token');
  check(tokenFile, 'Explicit FOUNDRY_REGISTRY_WRITER_TOKEN_FILE required for publication');
  // Do not retry an ambiguous registration. A subsequent publish checks for an existing run first.
  const fetchImpl = (url, init) => fetch(url, { ...init, signal: AbortSignal.timeout(30000) })
    .catch(() => Response.json({ error: 'Unknown Registry response. Reconcile the run before retrying.' }, { status: 503 }));
  return unifiedClient({ baseUrl: env.FOUNDRY_URL || 'http://127.0.0.1:4780', fetchImpl, token: readBearerToken({ tokenFile }) });
}

async function main([mode, ...args]) {
  if (mode === 'validate' && args.length === 1) {
    console.log(outputPlan(JSON.parse(await readFile(args[0]))).models.length);
    return;
  }
  const adapters = {
    colab: ['bash', 'run_pipeline.sh'], evolve: [process.execPath, 'evolve_registry.mjs'],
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
    (mode === 'readback' && [1, 2].includes(args.length)), 'Expected propose, request, colab, evolve, publish DIR or readback DIR [ARTIFACT_ID]');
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
