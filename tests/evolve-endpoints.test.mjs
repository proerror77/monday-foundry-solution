import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, writeFile, readFile, rm, access } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { checkRegistry, readback, serve, inspectInvocation } from '../research-pipeline/evolve_registry.mjs';

import { nativeProof } from '../research-pipeline/research.mjs';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const release = sha('test-release');
const job = randomUUID();

async function endpoint(t, { development = false, model, baseline = false, change = () => {} } = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'monday-endpoint-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const token = randomUUID();
  const endpointRid = 'rid.mdn.foundry.main.compute-endpoint.' + randomUUID();
  const start = development ? 1000 : 0;
  const view = {
    split: development ? 'inner_development' : 'train', feature: 'test-signal',
    rows: [-1, 0, 1].map((signal, i) => ({
      signal, forwardBps: signal * 12,
      availableMs: start + i * 100, decisionMs: start + i * 100, realizedMs: start + i * 100 + 50,
    })),
  };
  const input = development ? {
    op: 'evaluate_holdout', evolveJobId: job, modelArtifactDigest: sha(model), modelArtifactId: randomUUID(),
    holdoutSplitName: view.split, primaryMetric: 'meanNetBps', minSamples: 3,
    ...(baseline ? { isBaseline: true } : { trainingRunId: 'run-1', roundNumber: 1 }),
  } : {
    op: 'train', evolveJobId: job, modelName: 'ridge', targetVersion: 'v1', roundNumber: 1,
    trainingRunId: 'run-1', hyperparameters: { alpha: 1 }, trainingSplitName: 'train',
  };
  const policy = {
    studyId: 'study', planVersionId: 'plan', leaseId: 'lease', attemptId: randomUUID(),
    endpointId: randomUUID(), endpointName: development ? 'development' : 'training',
    datasetVersionId: randomUUID(), endpointConfigDigest: sha('registered-endpoint'),
    input, op: input.op, release, feature: view.feature, endpointRid, expiresAt: Date.now() / 1000 + 60,
    startMs: start, endMs: start + 500, sealedFromMs: 2000, idempotencyKey: randomUUID(),
    costUsd: 0, roundTripBps: 3, artifactPrefix: 'file://' + directory, modelDigest: input.modelArtifactDigest,
  };
  change({ policy, view, input });
  const bytes = JSON.stringify(view);
  policy.snapshotDigest = sha(bytes);
  input[development ? 'holdoutSnapshotDigest' : 'datasetSnapshotDigest'] = policy.snapshotDigest;
  await writeFile(join(directory, 'view.json'), bytes);
  await writeFile(join(directory, 'admission.json'), JSON.stringify(policy));
  if (model) await writeFile(join(directory, 'model.json'), model);
  const server = spawn('python3', ['research-pipeline/evolve_endpoint.py', directory, '--fixture', '--port', '0'], {
    env: { PATH: process.env.PATH, MONDAY_ENDPOINT_TOKEN: token }, stdio: ['ignore', 'pipe', 'inherit'],
  });
  t.after(async () => {
    if (server.exitCode === null && server.signalCode === null) {
      const exited = once(server, 'exit');
      server.kill();
      await exited;
    }
  });
  const [port] = await once(server.stdout, 'data', { signal: AbortSignal.timeout(5000) });
  const request = {
    input, invocationId: randomUUID(), ontology: 'MondayV2', ontologyRelease: release,
    executionMode: 'sync', functionName: null, endpointRid,
  };
  const headers = {
    'content-type': 'application/json', authorization: 'Bearer ' + token,
    'x-mdn-compute-invocation-id': request.invocationId, 'x-mdn-ontology': 'MondayV2',
    'x-mdn-compute-endpoint-rid': endpointRid, 'x-idempotency-key': policy.idempotencyKey,
  };
  const post = (changes = {}, extraHeaders = {}) => fetch('http://127.0.0.1:' + String(port).trim() + '/compute', {
    method: 'POST', headers: { ...headers, ...extraHeaders }, body: JSON.stringify({ ...request, ...changes }),
    signal: AbortSignal.timeout(5000),
  });
  return { directory, post, input, policy, request, token, headers };
}

test('Foundry sync train and independent development scoring use the same verified model', async t => {
  const training = await endpoint(t);
  const first = await training.post();
  assert.equal(first.status, 200);
  const result = await first.json();
  const model = await readFile(join(training.directory, result.artifactDigest));
  assert.equal(sha(model), result.artifactDigest);
  assert.equal(JSON.parse(model).slope, 8);
  const receipt = JSON.parse(await readFile(join(training.directory, 'receipt.json')));
  assert.equal(receipt.trainingRunId, training.input.trainingRunId);
  assert.equal(receipt.evolveJobId, job);
  assert.deepEqual(receipt.result, result);
  assert.equal(result.datasetSnapshotDigest, training.input.datasetSnapshotDigest);
  assert.deepEqual(await (await training.post()).json(), result);
  const id = randomUUID();
  assert.equal((await training.post({ invocationId: id }, { 'x-mdn-compute-invocation-id': id })).status, 409);
  const corrupt = await endpoint(t, { development: true, model });
  await writeFile(join(corrupt.directory, 'model.json'), '{}');
  assert.equal((await corrupt.post()).status, 400);
  const overlap = await endpoint(t, { development: true, model, change: ({ policy }) => { policy.startMs = 0; } });
  assert.equal((await overlap.post()).status, 400);
  for (const baseline of [true, false]) {
    const scorer = await endpoint(t, { development: true, model, baseline });
    const response = await scorer.post();
    assert.equal(response.status, 200);
    const score = await response.json();
    assert.equal(score.metrics.meanNetBps, 6);
    assert.equal(score.sampleCount, 3);
    assert.equal(score.modelArtifactDigest, result.artifactDigest);
    assert.equal(score.holdoutSnapshotDigest, scorer.input.holdoutSnapshotDigest);
    assert.equal((await scorer.post({ input: { ...scorer.input, holdoutSplitName: 'sealed_holdout' } })).status, 400);
  }
});

test('rejects requests outside the controller envelope before claiming work', async t => {
  const { post, input, directory } = await endpoint(t);
  assert.equal((await post({}, { authorization: 'wrong' })).status, 400);
  assert.equal((await post({ ontology: 'Other' })).status, 400);
  assert.equal((await post({ input: { ...input, hyperparameters: { alpha: 5 } } })).status, 400);
  await assert.rejects(access(join(directory, 'claim')), { code: 'ENOENT' });
  await writeFile(join(directory, 'view.json'), '{}');
  assert.equal((await post()).status, 400);
  assert.equal((await post()).status, 409);
});

test('refuses expired, late, overlapping or sealed data and never publishes success', async t => {
  for (const change of [
    ({ policy }) => { policy.expiresAt = 0; },
    ({ view }) => { view.rows[0].availableMs = 1; },
    ({ view }) => { view.rows[0].realizedMs = 150; },
    ({ policy }) => { policy.sealedFromMs = 200; },
    ({ view }) => { view.split = 'sealed_holdout'; },
  ]) {
    const { post, directory } = await endpoint(t, { change });
    assert.equal((await post()).status, 400);
    await assert.rejects(access(join(directory, 'receipt.json')), { code: 'ENOENT' });
  }
});

async function registryFor(attempt) {
  const { policy } = attempt;
  const worker = await readFile('research-pipeline/evolve_endpoint.py');
  const objects = {
    Study: { studyId: policy.studyId, state: 'Executing' },
    ResearchPlanVersion: {
      studyRef: policy.studyId, planVersionId: policy.planVersionId, datasetVersionRefs: [policy.datasetVersionId],
      approvalState: 'approved', proposedBy: 'research', approvedBy: 'reviewer', budgetRef: 'budget', codeDigest: sha(worker),
    },
    DatasetVersion: { snapshotId: policy.datasetVersionId, hash: policy.snapshotDigest },
    ComputeLease: {
      studyRef: policy.studyId, leaseId: policy.leaseId, state: 'Allocated', budgetRef: 'budget',
      requestId: digest(policy), expiresAt: new Date((policy.expiresAt + 1) * 1000).toISOString(),
      allocationReceiptRef: 'allocation',
    },
  };
  const services = {
    list_compute_endpoints: { items: [{
      ontology: 'MondayV2', id: policy.endpointId, name: policy.endpointName, rid: policy.endpointRid,
      status: 'active', kind: 'optimizer', configDigest: policy.endpointConfigDigest, secretRef: 'test',
      executionMode: 'sync', boundFunctions: [], activeModelBinding: null,
    }] },
  };
  const client = {
    async query({ type, where }) {
      const item = objects[type];
      assert.deepEqual(Object.keys(where).map(key => item[key]), Object.values(where));
      return { items: [{ properties: item }] };
    },
    async service(name, args) {
      const response = services[name];
      assert.ok(response, 'Unexpected Registry service ' + name);
      if (name === 'get_compute_invocation') assert.equal(args.invocationId, response.id);
      if (name === 'get_training_run') assert.equal(args.trainingRunId, response.id);
      if (name === 'get_model_artifact') assert.equal(args.artifactId, response.id);
      return response;
    },
  };
  return { objects, services, client };
}

test('controller checks the exact grant and reads back the same invocation through Registry services', async t => {
  const trainer = await endpoint(t);
  const { client, objects, services } = await registryFor(trainer);
  const { policy, input, request } = trainer;
  for (const [type, key, changed] of [
    ['ResearchPlanVersion', 'approvedBy', 'research'],
    ['ResearchPlanVersion', 'approvalState', 'proposed'],
    ['ComputeLease', 'state', 'Released'],
    ['ComputeLease', 'requestId', 'another-attempt'],
    ['DatasetVersion', 'hash', sha('other snapshot')],
  ]) {
    const original = objects[type][key];
    objects[type][key] = changed;
    await assert.rejects(checkRegistry(client, policy));
    objects[type][key] = original;
  }
  const registered = services.list_compute_endpoints.items[0];
  for (const [field, value] of [['boundFunctions', ['scoreStrategy']], ['activeModelBinding', { modelName: 'fixed' }]]) {
    const original = registered[field];
    registered[field] = value;
    await assert.rejects(checkRegistry(client, policy), /endpoint mismatch/);
    registered[field] = original;
  }
  await assert.rejects(checkRegistry(client, policy, () => policy.expiresAt * 1000));
  assert.equal((await checkRegistry(client, policy)).registryMatched, true);
  const result = await (await trainer.post()).json();
  const artifactId = randomUUID();
  const run = {
    ontology: 'MondayV2', id: input.trainingRunId, status: 'succeeded', invocationId: request.invocationId,
    datasetSnapshotDigest: policy.snapshotDigest, modelName: input.modelName, targetVersion: input.targetVersion,
    computeEndpointName: policy.endpointName, hyperparameters: input.hyperparameters,
  };
  const artifact = {
    ontology: 'MondayV2', id: artifactId, trainingRunId: run.id, artifactDigest: result.artifactDigest,
    artifactUri: result.artifactUri, modelName: run.modelName, modelVersion: run.targetVersion,
  };
  function invocation(attempt, output) {
    return {
      ontology: 'MondayV2', id: attempt.request.invocationId,
      status: 'succeeded', completedAt: new Date().toISOString(), result: output,
      endpointId: attempt.policy.endpointId, endpointRid: attempt.policy.endpointRid,
      endpointConfigDigest: attempt.policy.endpointConfigDigest, idempotencyKey: attempt.policy.idempotencyKey,
      inputDigest: digest(attempt.input), outputDigest: digest(output),
    };
  }
  services.get_compute_invocation = invocation(trainer, result);
  services.get_training_run = run;
  services.get_model_artifact = artifact;
  objects.ComputeLease.state = 'Released';
  const unavailable = {
    ...client,
    service(name, args) {
      if (name === 'get_model_artifact') throw Object.assign(new Error(), { status: 404 });
      return client.service(name, args);
    },
  };
  await assert.rejects(readback(unavailable, trainer.directory, artifactId), /Registry provenance unavailable/);
  services.get_compute_invocation.invocationId = randomUUID();
  await assert.rejects(inspectInvocation(client, request.invocationId), /identity mismatch/);
  delete services.get_compute_invocation.invocationId;
  const proof = await readback(client, trainer.directory, artifactId);
  assert.equal(proof.invocationId, request.invocationId);
  objects.ResearchPlanVersion.codeDigest = sha('prior approved worker');
  const unified = await nativeProof(client, trainer.directory, artifactId);
  assert.equal(unified.codeDigest, sha('prior approved worker'));
  assert.equal(unified.inputDigest, services.get_compute_invocation.inputDigest);
  await assert.rejects(checkRegistry(client, policy), /worker identity/);
  assert.equal(unified.schema, 'monday.research.readback.v1');
  assert.equal(unified.invocationId, proof.invocationId);
  assert.equal(unified.models[0].artifactDigest, proof.artifactDigest);
  run.invocationId = null;
  await assert.rejects(readback(client, trainer.directory, artifactId), /Training provenance/);
  run.invocationId = request.invocationId;
  services.get_compute_invocation.outputDigest = sha('different result');
  await assert.rejects(readback(client, trainer.directory, artifactId), /terminal result/);

  const model = await readFile(join(trainer.directory, result.artifactDigest));
  const scorer = await endpoint(t, { development: true, model, change: ({ input }) => { input.modelArtifactId = artifactId; } });
  const evaluation = await registryFor(scorer);
  assert.equal((await checkRegistry(evaluation.client, scorer.policy)).registryMatched, true);
  const score = await (await scorer.post()).json();
  evaluation.services.get_compute_invocation = invocation(scorer, score);
  evaluation.services.get_model_artifact = artifact;
  evaluation.services.get_training_run = run;
  const read = await readback(evaluation.client, scorer.directory, artifactId);
  assert.equal(read.artifactDigest, proof.artifactDigest);
  await writeFile(join(scorer.directory, 'model.json'), '{}');
  await assert.rejects(readback(evaluation.client, scorer.directory, artifactId), /Model bytes/);
});

test('managed endpoint rechecks approval after startup and before publishing output', async t => {
  const trainer = await endpoint(t);
  const { client, objects } = await registryFor(trainer);
  const ready = Promise.withResolvers();
  const running = serve(client, trainer.directory, 0, trainer.token,
    ({ port }, stop) => ready.resolve({ port, stop }));
  const { port, stop } = await Promise.race([ready.promise, running]);
  t.after(async () => { stop(); await running; });
  const invoke = () => fetch('http://127.0.0.1:' + port + '/compute', {
    method: 'POST', headers: trainer.headers, body: JSON.stringify(trainer.request),
    signal: AbortSignal.timeout(5000),
  });
  objects.ComputeLease.state = 'Released';
  assert.equal((await invoke()).status, 400);
  await assert.rejects(access(join(trainer.directory, 'claim')), { code: 'ENOENT' });
  objects.ComputeLease.state = 'Allocated';
  let checks = 0;
  const query = client.query;
  client.query = async request => {
    if (request.type === 'ComputeLease' && ++checks === 2) objects.ComputeLease.state = 'Released';
    return query(request);
  };
  assert.equal((await invoke()).status, 400);
  await assert.rejects(access(join(trainer.directory, 'receipt.json')), { code: 'ENOENT' });
});

test('managed endpoint returns the admitted fit and replays the same receipt', async t => {
  const trainer = await endpoint(t);
  const { client } = await registryFor(trainer);
  const ready = Promise.withResolvers();
  const running = serve(client, trainer.directory, 0, trainer.token,
    ({ port }, stop) => ready.resolve({ port, stop }));
  const { port, stop } = await Promise.race([ready.promise, running]);
  t.after(async () => { stop(); await running; });
  for (let i = 0; i < 2; i++) {
    const response = await fetch('http://127.0.0.1:' + port + '/compute', {
      method: 'POST', headers: trainer.headers, body: JSON.stringify(trainer.request),
      signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, 200);
    const receipt = JSON.parse(await readFile(join(trainer.directory, 'receipt.json')));
    assert.deepEqual(await response.json(), receipt.result);
  }
});
