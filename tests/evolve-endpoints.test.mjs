import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, writeFile, readFile, rm, access, symlink, mkdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { completeComputeInvocationSchema } from '@mdn-foundry/engine/packages/runtime/compute-registry.js';
import { checkRegistry, readback, serve, inspectInvocation, inspectScoring } from '../research-pipeline/evolve_registry.mjs';

import { nativeProof, verifyRound } from '../research-pipeline/research.mjs';
import { executionTools } from '../research-pipeline/agents_reader.mjs';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const release = sha('test-release');
const job = randomUUID();
const horizon = 8 * 3_600_000;

async function endpoint(t, { development = false, model, baseline = false, change = () => {}, managed = false,
  native = false, trainingStages = ['supervised_return', 'offline_dqn'] } = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'monday-endpoint-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const token = randomUUID();
  const endpointRid = 'rid.mdn.foundry.main.compute-endpoint.' + randomUUID();
  const start = development ? 7 * horizon : 0;
  const view = {
    split: development ? 'inner_development' : 'train', feature: 'test-signal',
    rows: [-1, 0, 1].map((signal, i) => ({
      signal, forwardBps: signal * 100,
      availableMs: start + i * horizon, decisionMs: start + i * horizon, realizedMs: start + (i + 1) * horizon,
    })),
  };
  const input = development ? {
    op: 'evaluate_holdout', modelArtifactDigest: sha(model), modelArtifactId: randomUUID(),
    holdoutSplitName: view.split, primaryMetric: 'meanNetBps', minSamples: 3,
    ...(baseline ? { isBaseline: true } : { trainingRunId: 'run-1' }),
  } : {
    op: 'train', modelName: 'dlrl_dqn_v1', targetVersion: 'v1',
    trainingRunId: 'run-1', hyperparameters: { learningRate: 0.01 }, trainingSplitName: 'train',
  };
  if (native) {
    input.evolveJobId = job;
    if (!baseline) input.roundNumber = 1;
  }
  const policy = {
    trainingStages, studyId: 'study', planVersionId: 'plan', leaseId: 'lease', attemptId: randomUUID(),
    endpointId: randomUUID(), endpointName: development ? 'development' : 'training',
    datasetVersionId: randomUUID(), endpointConfigDigest: sha('registered-endpoint'),
    input, op: input.op, release, feature: view.feature, endpointRid, expiresAt: Date.now() / 1000 + 60,
    startMs: start, endMs: start + 4 * horizon, sealedFromMs: 11 * horizon, idempotencyKey: randomUUID(),
    costUsd: 0, roundTripBps: 15, artifactPrefix: 'file://' + directory, modelDigest: input.modelArtifactDigest,
  };
  change({ policy, view, input });
  const bytes = JSON.stringify(view);
  policy.snapshotDigest = sha(bytes);
  input[development ? 'holdoutSnapshotDigest' : 'datasetSnapshotDigest'] = policy.snapshotDigest;
  await writeFile(join(directory, 'view.json'), bytes);
  await writeFile(join(directory, 'admission.json'), JSON.stringify(policy));
  if (model) await writeFile(join(directory, 'model.json'), model);
  let port;
  if (!managed) {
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
    [port] = await once(server.stdout, 'data', { signal: AbortSignal.timeout(5000) });
  }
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
  const network = JSON.parse(model);
  assert.equal(network.kind, 'dlrl_dqn_v1');
  assert.equal(network.learningRate, training.input.hyperparameters.learningRate);
  assert.equal(network.horizonMs, horizon);
  assert.equal(network.roundTripBps, 15);
  assert.deepEqual(network.layers.map(layer => layer.length), [6, 6, 3]);
  assert.equal(network.trainingSnapshot, training.policy.snapshotDigest);
  assert.equal(network.trainingEndMs, training.policy.endMs);
  const receipt = JSON.parse(await readFile(join(training.directory, 'receipt.json')));
  assert.equal(receipt.trainingRunId, training.input.trainingRunId);
  assert.equal(receipt.evolveJobId, null);
  assert.deepEqual(receipt.trainingStages, training.policy.trainingStages);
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
    assert.deepEqual(score.metrics, { meanNetBps: 170 / 3, executedCount: 2, safetyScore: 1 });
    assert.equal(score.sampleCount, 3);
    assert.equal(score.modelArtifactDigest, result.artifactDigest);
    assert.equal(score.holdoutSnapshotDigest, scorer.input.holdoutSnapshotDigest);
    assert.equal((await scorer.post({ input: { ...scorer.input, holdoutSplitName: 'sealed_holdout' } })).status, 400);
  }
});

test('safetyScore counts break-even executions but excludes flat decisions', async t => {
  const training = await endpoint(t);
  const { artifactDigest } = await (await training.post()).json();
  const model = await readFile(join(training.directory, artifactDigest));
  const mixed = await endpoint(t, { development: true, model, change: ({ view }) => {
    // A short breaks even after costs, the middle row abstains and the long loses six bps.
    view.rows[0].forwardBps = -15;
    view.rows[1].forwardBps = 200;
    view.rows[2].forwardBps = 9;
  } });
  assert.deepEqual((await (await mixed.post()).json()).metrics,
    { meanNetBps: -2, executedCount: 2, safetyScore: 0.5 });
  const flat = await endpoint(t, { development: true, model, change: ({ view }) => {
    for (const row of view.rows) row.signal = 0;
  } });
  assert.deepEqual((await (await flat.post()).json()).metrics,
    { meanNetBps: 0, executedCount: 0, safetyScore: 0 });
});

test('fitted Q uses only contiguous next states and charges the round trip once', () => {
  execFileSync('python3', ['-I', '-B', '-c', String.raw`
import runpy
worker = runpy.run_path('research-pipeline/evolve_endpoint.py')
h = 8 * 3600_000
rows = [(-1, -40, 0, h), (0, 0, h, 2*h), (1, 20, 3*h, 4*h)]
# Future value from the frozen next-state network affects all actions equally.
# A gap terminates row two. The last row has no successor.
targets = worker['bellman_targets'](rows, [[999, 0, 0], [0, 10, 5], [100, 0, 0]], 1)
assert [list(y) for y in targets] == [[34, 9, -46], [-15, 0, -15], [-35, 0, 5]], targets
`]);
});

test('training updates the fitted network when only the episode boundary changes', () => {
  execFileSync('python3', ['-I', '-B', '-c', String.raw`
import json, runpy
worker = runpy.run_path('research-pipeline/evolve_endpoint.py')
h = 8 * 3600_000
def train(gap):
    rows = [(-1, -100, 0, h), (0, 0, h, 2*h), (1, 100, 2*h+gap, 3*h+gap)]
    policy = dict(trainingStages=['supervised_return', 'offline_dqn'],
                  input=dict(trainingRunId='run',hyperparameters=dict(learningRate=0.01)),
                  snapshotDigest=worker['digest'](worker['encode'](rows)),feature='f',
                  artifactPrefix='model:',endMs=4*h,costUsd=0)
    return json.loads(worker['fit'](rows,policy)[1])
connected = train(0)
assert connected == train(0)
# Same features, labels and scaling. Only the RL continuation targets change.
gapped = train(h//2)
assert all(connected[k] == gapped[k] for k in ('signalMean', 'signalScale', 'returnScale'))
assert connected['layers'] != gapped['layers']
`]);
});

test('training rejects old or invalid parameters even when the admission and request agree', async t => {
  for (const hyperparameters of [
    { alpha: 1 }, { learningRate: 0.01, alpha: 1 }, { learningRate: 0.0009 },
    { learningRate: 0.031 }, { learningRate: true }, { learningRate: '0.01' },
  ]) {
    const { post, directory } = await endpoint(t, { change: ({ input }) => { input.hyperparameters = hyperparameters; } });
    assert.equal((await post()).status, 400);
    await assert.rejects(access(join(directory, 'receipt.json')), { code: 'ENOENT' });
  }
});

test('development rejects recipe, cost and horizon drift even with the right artifact digest', async t => {
  const training = await endpoint(t);
  const { artifactDigest } = await (await training.post()).json();
  const model = await readFile(join(training.directory, artifactDigest));
  for (const change of [
    ({ policy }) => { policy.trainingStages = ['supervised_return']; },
    ({ policy }) => { policy.roundTripBps = 1; },
    ({ view }) => { for (const row of view.rows) row.realizedMs -= 1; },
  ]) {
    const { post, directory } = await endpoint(t, { development: true, model, change });
    assert.equal((await post()).status, 400);
    await assert.rejects(access(join(directory, 'receipt.json')), { code: 'ENOENT' });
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
    ({ view }) => { view.rows[1].decisionMs--; view.rows[1].availableMs--; view.rows[1].realizedMs--; },
    ({ view }) => { view.rows[2].realizedMs--; },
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
      dependencies: JSON.stringify({ trainingStages: policy.trainingStages }),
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

function registration({ policy, input, request }, result, artifactId) {
  const run = {
    ontology: 'MondayV2', id: input.trainingRunId, status: 'succeeded', invocationId: request.invocationId,
    datasetSnapshotDigest: policy.snapshotDigest, modelName: input.modelName, targetVersion: input.targetVersion,
    computeEndpointName: policy.endpointName, hyperparameters: input.hyperparameters,
  };
  const artifact = {
    ontology: 'MondayV2', id: artifactId, trainingRunId: run.id, artifactDigest: result.artifactDigest,
    artifactUri: result.artifactUri, modelName: run.modelName, modelVersion: run.targetVersion,
  };
  return { run, artifact };
}

function invocation(attempt, output) {
  return {
    ontology: 'MondayV2', id: attempt.request.invocationId,
    status: 'succeeded', completedAt: new Date().toISOString(), result: output,
    endpointId: attempt.policy.endpointId, endpointRid: attempt.policy.endpointRid,
    endpointConfigDigest: attempt.policy.endpointConfigDigest, idempotencyKey: attempt.policy.idempotencyKey,
    inputDigest: digest(attempt.input), outputDigest: digest(output),
  };
}

const missingBudget = { status: 'missing', budgetReservationId: null, ledgerEntryId: null };

test('bound scoring reports only the verified scoring invocation budget references', async () => {
  const result = { prediction: 0.2 };
  const model = { ontology: 'MondayV2', modelName: 'dlrl_dqn_v1', modelVersion: 'v1' };
  const record = {
    ...model, id: randomUUID(), status: 'succeeded', completedAt: new Date().toISOString(), modelBindingId: randomUUID(),
    result, outputDigest: digest(result), modelArtifactDigest: sha('model'), endpointId: randomUUID(),
  };
  const artifactId = randomUUID(), trainingRunId = randomUUID();
  const services = {
    get_compute_invocation: record,
    get_model_artifact: { ...model, id: artifactId, trainingRunId, artifactDigest: record.modelArtifactDigest },
    get_training_run: { ...model, id: trainingRunId, targetVersion: model.modelVersion, status: 'succeeded',
      invocationId: randomUUID(), budgetReservationId: randomUUID(), ledgerEntryId: randomUUID() },
  };
  const inspect = () => inspectScoring({ service: name => services[name] }, record.id, artifactId);
  assert.deepEqual((await inspect()).budgetReferences, missingBudget);
  const budgetReservationId = randomUUID(), ledgerEntryId = randomUUID();
  for (const [reservation, entry, status] of [
    [null, null, 'missing'], [budgetReservationId, null, 'partial'], [null, ledgerEntryId, 'partial'],
    [budgetReservationId, ledgerEntryId, 'both_reported'], ['res_' + budgetReservationId, 'le_' + ledgerEntryId, 'both_reported'],
    ['x', 'x'.repeat(200), 'both_reported'], ['same', 'same', 'both_reported'],
  ]) {
    const refs = { budgetReservationId: reservation, ledgerEntryId: entry };
    Object.assign(record, refs);
    assert.deepEqual((await inspect()).budgetReferences, { status, ...refs });
  }
  for (const invalid of ['', '  ', ' x', 'x ', 'x\ny', 'x\u0085y', 'x'.repeat(201), [randomUUID()], 7]) {
    record.ledgerEntryId = invalid;
    await assert.rejects(inspect(), /Invalid invocation budget references/);
  }
});

test('both roles admit exactly the approved recipe without an Evolve job', async t => {
  for (const trainingStages of [['supervised_return'], ['offline_dqn'], ['supervised_return', 'offline_dqn']]) {
    const train = await endpoint(t, { trainingStages });
    const artifactId = randomUUID();
    const grant = await registryFor(train);
    assert.equal((await checkRegistry(grant.client, train.policy)).registryMatched, true);
    const result = await (await train.post()).json();
    const model = await readFile(join(train.directory, result.artifactDigest));
    assert.deepEqual(JSON.parse(model).trainingStages, trainingStages);
    const dev = await endpoint(t, { development: true, model, trainingStages,
      change({ input }) { input.modelArtifactId = artifactId; } });
    for (const attempt of [train, dev]) {
      const { policy, input } = attempt;
      assert.equal('evolveJobId' in input || 'roundNumber' in input, false);
      const { client, objects } = await registryFor(attempt);
      assert.equal((await checkRegistry(client, policy)).registryMatched, true);
      if (attempt === dev) assert.equal((await dev.post()).status, 200);
      for (const stages of [undefined, [], ['offline_dqn', 'supervised_return'],
        trainingStages.length === 2 ? ['supervised_return'] : ['supervised_return', 'offline_dqn']]) {
        const drift = { ...policy, trainingStages: stages };
        if (stages === undefined) delete drift.trainingStages;
        objects.ComputeLease.requestId = digest(drift);
        await assert.rejects(checkRegistry(client, drift), /Training stages/);
      }
    }
  }
});

test('native compute correlation must be a complete pair', async t => {
  for (const fields of [{ evolveJobId: job }, { roundNumber: 1 }, { evolveJobId: job, roundNumber: 0 }]) {
    const train = await endpoint(t, { change({ input }) { Object.assign(input, fields); } });
    const { client } = await registryFor(train);
    await assert.rejects(checkRegistry(client, train.policy), /native round/);
    assert.equal((await train.post()).status, 400);
  }
});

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
  const { run, artifact } = registration(trainer, result, artifactId);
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
  Object.assign(services.get_compute_invocation, { budgetReservationId: randomUUID(), ledgerEntryId: randomUUID() });
  assert.equal(JSON.stringify(await nativeProof(client, trainer.directory, artifactId)), JSON.stringify(unified));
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

test('native evidence predating training recipes stays readable but cannot authorize compute', async t => {
  const train = await endpoint(t, { native: true, managed: true, change({ policy }) { delete policy.trainingStages; } });
  const { policy, directory, request, input } = train;
  const { client, objects, services } = await registryFor(train);
  objects.ResearchPlanVersion.dependencies = JSON.stringify({ modelKind: 'dlrl_dqn_v1' });
  await assert.rejects(checkRegistry(client, policy), /Training stages/);
  objects.ResearchPlanVersion.codeDigest = sha('prior approved worker');
  objects.ComputeLease.state = 'Released';
  const bytes = 'historical artifact';
  const result = { artifactDigest: sha(bytes), artifactUri: 'model:prior', trainingCostUsd: policy.costUsd,
    datasetSnapshotDigest: policy.snapshotDigest };
  const artifactId = randomUUID();
  const { run, artifact } = registration(train, result, artifactId);
  Object.assign(services, { get_compute_invocation: invocation(train, result), get_training_run: run,
    get_model_artifact: artifact });
  const { studyId, planVersionId, leaseId, attemptId } = policy;
  const receipt = { studyId, planVersionId, leaseId, attemptId, result, invocationId: request.invocationId,
    evolveJobId: job, trainingRunId: input.trainingRunId };
  await writeFile(join(directory, result.artifactDigest), bytes);
  await writeFile(join(directory, 'receipt.json'), JSON.stringify(receipt));
  assert.equal((await readback(client, directory, artifactId)).invocationId, request.invocationId);
  await writeFile(join(directory, 'receipt.json'), JSON.stringify({ ...receipt, evolveJobId: null }));
  await assert.rejects(readback(client, directory, artifactId), /receipt mismatch/);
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

// The managed worker only sees this fake Colab executable and Python on PATH.
const offlineCli = String.raw`#!/usr/bin/env python3
import os, sys, subprocess
from pathlib import Path
assert 'MONDAY_ENDPOINT_TOKEN' not in os.environ
assert sys.argv[6] == 'leased-session'
root = Path(sys.argv[3]).parent / 'colab'
op = sys.argv[4]
if op == 'upload':
    (root/Path(sys.argv[8]).name).write_bytes(Path(sys.argv[7]).read_bytes())
elif op == 'exec':
    subprocess.check_output = lambda *args, **kwargs: 'Tesla T4'
    exec(sys.stdin.read().replace('/content/', str(root) + '/'), {})
elif op == 'download':
    Path(sys.argv[8]).write_bytes((root/Path(sys.argv[7]).name).read_bytes())
else:
    raise AssertionError('Worker cannot manage the lease')
`;

async function asyncFixture(t, model) {
  const workerDigest = sha(await readFile('research-pipeline/evolve_endpoint.py'));
  const transportDigest = sha(await readFile('research-pipeline/evolve_colab.py'));
  const attempt = await endpoint(t, { managed: true, model, development: !!model, change({ policy }) {
    Object.assign(policy, { executionMode: 'async_callback', backend: 'colab', gpu: 'T4', poolRef: 'colab:test:T4',
      timeoutSeconds: 300, expiresAt: Date.now() / 1000 + 360, workerDigest, transportDigest });
  } });
  const { policy, request, token, directory, headers } = attempt;
  request.executionMode = 'async_callback';
  const { client, objects, services } = await registryFor(attempt);
  objects.ResearchPlanVersion.codeDigest = digest({ workerDigest, transportDigest });
  objects.ComputeLease.poolRef = policy.poolRef;
  const sessionName = objects.ComputeLease.externalLeaseId = 'leased-session';
  const observedAt = new Date().toISOString();
  const { leaseId, planVersionId, poolRef } = policy;
  const { codeDigest } = objects.ResearchPlanVersion;
  objects.ExecutionReceipt = {
    receiptId: objects.ComputeLease.allocationReceiptRef, operationId: 'AllocateCompute', status: 'allocated',
    providerRef: 'colab', verifiedSource: 'colab-cli:adc', externalId: sessionName, observedAt,
    payloadDigest: sha(JSON.stringify({ leaseId, planVersionId, codeDigest, sessionName, poolRef, observedAt })),
  };
  await writeFile(join(directory, 'colab.json'), '{}');
  const registered = services.list_compute_endpoints.items[0];
  Object.assign(registered, {
    kind: 'gpu_compute', executionMode: 'async_callback',
    inputSchema: { type: 'object', required: model ?
      ['op', 'modelArtifactDigest', 'holdoutSnapshotDigest', 'holdoutSplitName', 'minSamples'] :
      ['op', 'trainingRunId', 'datasetSnapshotDigest', 'trainingSplitName', 'hyperparameters'] },
    outputSchema: { type: 'object', required: model ?
      ['modelArtifactDigest', 'holdoutSnapshotDigest', 'sampleCount', 'metrics', 'evalCostUsd'] :
      ['artifactDigest', 'artifactUri', 'trainingCostUsd', 'datasetSnapshotDigest'] },
  });
  const invocation = services.get_compute_invocation = {
    ontology: 'MondayV2', id: request.invocationId, invocationId: request.invocationId, status: 'pending',
    functionName: null, modelArtifactDigest: null, modelBindingId: null, externalJobId: null,
    endpointId: registered.id, endpointRid: registered.rid, endpointConfigDigest: registered.configDigest,
    inputDigest: digest(request.input), idempotencyKey: policy.idempotencyKey,
  };
  const bin = join(directory, 'bin');
  await mkdir(bin);
  await symlink(execFileSync('python3', ['-c', 'import sys;print(sys.executable)'], { encoding: 'utf8' }).trim(),
    join(bin, 'python3'));
  await writeFile(join(bin, 'colab'), offlineCli, { mode: 0o700 });
  const callbacks = [];
  async function start({ lost = false, missing = false } = {}) {
    const writer = { async service(name, data) {
      assert.equal(name, 'complete_compute_invocation');
      callbacks.push(completeComputeInvocationSchema.parse(data));
      if (!missing) Object.assign(invocation, data, { completedAt: new Date().toISOString(),
        outputDigest: data.result ? digest(data.result) : null });
      if (lost) throw new Error('Response lost');
      return data;
    } };
    const ready = Promise.withResolvers();
    const previous = process.env.PATH;
    process.env.PATH = bin;
    const running = serve(client, directory, 0, token, ({ port }, stop) => ready.resolve({ port, stop }), writer);
    const { port, stop } = await Promise.race([ready.promise, running]).finally(() => { process.env.PATH = previous; });
    t.after(async () => { stop(); await running.catch(() => {}); });
    async function post(changes = {}) {
      const response = await fetch('http://127.0.0.1:' + port + '/compute', {
        method: 'POST', headers, body: JSON.stringify({ ...request, ...changes }), signal: AbortSignal.timeout(20000),
      });
      if (response.status === 202) {
        const ack = await response.json();
        assert.deepEqual(ack, { status: 'queued', jobId: 'monday:' + request.invocationId });
        Object.assign(invocation, { status: ack.status, externalJobId: ack.jobId });
      }
      return response.status;
    }
    return { running, post, stop };
  }
  return { ...attempt, client, objects, services, endpoint: registered, invocation, callbacks, start };
}

test('managed async train and inner development complete the same native invocation after the queue acknowledgement', async t => {
  let model;
  for (const development of [false, true]) {
    const fixture = await asyncFixture(t, model);
    const { directory, request, callbacks, invocation, policy, objects, client, services } = fixture;
    const { running, post } = await fixture.start({ lost: !development });
    assert.equal(await post({ executionMode: 'sync' }), 400);
    invocation.functionName = 'bound';
    assert.equal(await post(), 400);
    invocation.functionName = null;
    await assert.rejects(access(join(directory, 'claim')), { code: 'ENOENT' });
    assert.equal(await post(), 202);
    await running;
    assert.equal(callbacks.length, 1);
    assert.equal(callbacks[0].invocationId, request.invocationId);
    assert.equal(callbacks[0].status, 'succeeded');
    const { result } = callbacks[0];
    const staged = JSON.parse(await readFile(join(directory, 'colab', 'session.json')));
    assert.equal(staged.session, objects.ComputeLease.externalLeaseId);
    assert.equal(staged.invocationId, request.invocationId);
    if (development) {
      assert.equal(result.metrics.meanNetBps, 170 / 3);
      assert.equal(result.modelArtifactDigest, sha(model));
    } else {
      model = await readFile(join(directory, result.artifactDigest));
      assert.equal(sha(model), result.artifactDigest);
      const artifactId = randomUUID();
      services.get_training_run = { ontology: 'MondayV2', id: request.input.trainingRunId, status: 'succeeded',
        invocationId: request.invocationId, datasetSnapshotDigest: policy.snapshotDigest, modelName: 'dlrl_dqn_v1',
        targetVersion: 'v1', computeEndpointName: policy.endpointName, hyperparameters: request.input.hyperparameters };
      services.get_model_artifact = { ontology: 'MondayV2', id: artifactId, modelName: 'dlrl_dqn_v1', modelVersion: 'v1',
        trainingRunId: request.input.trainingRunId, artifactUri: result.artifactUri, artifactDigest: result.artifactDigest };
      objects.ComputeLease.state = 'Released';
      assert.equal((await readback(client, directory, artifactId)).invocationId, request.invocationId);
      invocation.externalJobId = 'another-job';
      await assert.rejects(readback(client, directory, artifactId), /callback job/);
    }
  }
});

test('async cannot dispatch through an unapproved backend, stale worker, wrong role or verification probe', async t => {
  const { client, directory, token, policy, objects, endpoint } = await asyncFixture(t);
  await assert.rejects(serve(client, directory, 0, token, () => {}), /callback writer/);
  for (const patch of [{ gpu: 'A100' }, { backend: 'local' }, { timeoutSeconds: 0 }, { transportDigest: sha('other') },
    { input: { ...policy.input, workerMode: 'verification' } }]) {
    await assert.rejects(checkRegistry(client, { ...policy, ...patch }));
  }
  for (const [field, value] of [['externalId', 'unleased-session'], ['verifiedSource', 'other'],
    ['operationId', 'ReleaseCompute'], ['payloadDigest', sha('unbound')]]) {
    const previous = objects.ExecutionReceipt[field];
    objects.ExecutionReceipt[field] = value;
    await assert.rejects(checkRegistry(client, policy), /allocation receipt/);
    objects.ExecutionReceipt[field] = previous;
  }
  objects.ComputeLease.poolRef = 'other:T4';
  await assert.rejects(checkRegistry(client, policy), /pool/);
  objects.ComputeLease.poolRef = policy.poolRef;
  endpoint.inputSchema.required.push('holdoutSplitName');
  await assert.rejects(checkRegistry(client, policy), /endpoint mismatch/);
  await assert.rejects(access(join(directory, 'claim')), { code: 'ENOENT' });
});

test('unconfirmed callback is never accepted, and a replay cannot execute twice', async t => {
  const fixture = await asyncFixture(t);
  const { running, post } = await fixture.start({ missing: true });
  assert.equal(await post(), 202);
  await assert.rejects(running, /Unconfirmed compute callback/);
  Object.assign(fixture.invocation, { status: 'pending', externalJobId: null });
  const retry = await fixture.start();
  assert.equal(await retry.post(), 409);
  assert.equal(fixture.callbacks.length, 1);
});

test('revocation after queue leads to a failed callback and no provider dispatch', async t => {
  const fixture = await asyncFixture(t);
  const query = fixture.client.query;
  fixture.client.query = async args => {
    if (fixture.invocation.status === 'queued') fixture.objects.ComputeLease.state = 'Released';
    return query(args);
  };
  const { running, post } = await fixture.start();
  assert.equal(await post(), 202);
  await assert.rejects(running, /attempt failed/);
  assert.equal(fixture.callbacks[0].status, 'failed');
  await assert.rejects(access(join(fixture.directory, 'colab')), { code: 'ENOENT' });
  await assert.rejects(access(join(fixture.directory, 'receipt.json')), { code: 'ENOENT' });
});

test('stop during final queued read blocks a successful native callback', async t => {
  const fixture = await asyncFixture(t);
  const { running, post, stop } = await fixture.start();
  const service = fixture.client.service;
  let queuedReads = 0;
  fixture.client.service = async (name, args) => {
    const value = await service(name, args);
    if (name === 'get_compute_invocation' && value.status === 'queued' && ++queuedReads === 2) stop();
    return value;
  };
  assert.equal(await post(), 202);
  await assert.rejects(running, /attempt failed/);
  assert.equal(fixture.callbacks.length, 1);
  assert.equal(fixture.callbacks[0].status, 'failed');
  assert.equal(fixture.callbacks[0].result, undefined);
  await access(join(fixture.directory, 'colab', 'session.json'));
});

test('one native Agents round binds both approved Foundry attempts to the same challenger', async t => {
  const train = await endpoint(t, { native: true });
  const output = await (await train.post()).json();
  const artifactId = randomUUID();
  const { run, artifact } = registration(train, output, artifactId);
  const model = await readFile(join(train.directory, output.artifactDigest));
  const dev = await endpoint(t, { native: true, development: true, model, change: ({ policy, input }) => {
    policy.leaseId = 'lease-development';
    input.modelArtifactId = artifactId;
  } });
  const score = await (await dev.post()).json();
  const training = await registryFor(train);
  const development = await registryFor(dev);
  training.objects.ResearchPlanVersion.datasetVersionRefs.push(dev.policy.datasetVersionId);
  development.objects.ResearchPlanVersion = training.objects.ResearchPlanVersion;
  for (const [registry, attempt, result] of [[training, train, output], [development, dev, score]]) {
    Object.assign(registry.services, {
      get_compute_invocation: invocation(attempt, result), get_model_artifact: artifact, get_training_run: run,
    });
    registry.objects.ComputeLease.state = 'Released';
  }
  const client = {
    base: 'https://example.invalid',
    query(q) {
      return (q.where.leaseId === dev.policy.leaseId || q.where.snapshotId === dev.policy.datasetVersionId ?
        development : training).client.query(q);
    },
    service(name, args) {
      return (args.invocationId === dev.request.invocationId ? development : training).client.service(name, args);
    },
  };
  const teamId = randomUUID(), serverId = randomUUID(), tenant = randomUUID();
  const args = { teamId, serverId, jobId: job, roundNumber: 1, trainDir: train.directory, developmentDir: dev.directory };
  const teamPath = '/api/teams/' + teamId + '/mcp-servers';
  const server = {
    id: serverId, team_id: teamId, status: 'active', transport: 'streamable_http', tool_allowlist: [...executionTools],
    config: { endpoint: client.base + '/mcp', auth_secret_ref: 'vault:exec',
      pinned_ontology: 'MondayV2', pinned_organization_id: 'monday' },
  };
  const round = {
    id: randomUUID(), job_id: job, tenant_id: tenant, round_number: 1, round_state: 'completed',
    completed_at: new Date().toISOString(), constraints_passed: false, selected_as_best: false,
    training_invocation_id: train.request.invocationId, holdout_invocation_id: dev.request.invocationId,
    training_idempotency_key: train.policy.idempotencyKey, hyperparams_json: train.input.hyperparameters,
    training_run_id: run.id, model_artifact_id: artifactId, model_artifact_digest: output.artifactDigest,
    candidate_digest: 'sha256:' + output.artifactDigest,
  };
  const config = {
    training_split_name: 'train', holdout_split_name: 'inner_development', primary_metric: 'meanNetBps', min_samples: 3,
    training_snapshot_digest: train.policy.snapshotDigest, holdout_snapshot_digest: dev.policy.snapshotDigest,
  };
  const detail = {
    id: job, team_id: teamId, tenant_id: tenant, foundry_mcp_server_id: serverId, target_kind: 'compute_ml',
    training_compute_endpoint_id: train.policy.endpointId, holdout_eval_compute_endpoint_id: dev.policy.endpointId,
    inference_compute_endpoint_id: randomUUID(), holdout_dataset_config_json: config, rounds: [round],
  };
  const read = path => {
    if (path === teamPath) return [server];
    if (path === teamPath + '/' + serverId + '/health') return {
      healthy: true, server_id: serverId, team_id: teamId, status: 'active',
      checks: {
        auth_secret_resolved: true, endpoint_reachable: true, pinned_ontology: 'MondayV2',
        pinned_organization_id: 'monday', transport: 'streamable_http', tool_allowlist_count: executionTools.length,
      },
    };
    assert.equal(path, '/api/evolve/jobs/' + job);
    return detail;
  };
  const verify = (overrides = {}) => verifyRound(client, { ...args, ...overrides }, read);
  assert.deepEqual(await verify(), {
    teamId, serverId, jobId: job, roundNumber: 1, roundId: round.id, studyId: 'study', planVersionId: 'plan',
    trainingInvocationId: train.request.invocationId, developmentInvocationId: dev.request.invocationId,
    trainingRunId: run.id, artifactId, artifactDigest: output.artifactDigest,
    budgetReferences: { training: missingBudget, development: missingBudget },
  });
  const trainRefs = { budgetReservationId: randomUUID(), ledgerEntryId: randomUUID() };
  const devRefs = { budgetReservationId: trainRefs.ledgerEntryId, ledgerEntryId: null };
  Object.assign(training.services.get_compute_invocation, trainRefs);
  const devInvocation = development.services.get_compute_invocation;
  Object.assign(devInvocation, devRefs);
  assert.deepEqual((await verify()).budgetReferences, {
    training: { status: 'both_reported', ...trainRefs }, development: { status: 'partial', ...devRefs },
  });
  for (const field of ['budgetReservationId', 'ledgerEntryId']) {
    devInvocation[field] = trainRefs[field];
    await assert.rejects(verify(), /Reused budget reference/);
    devInvocation[field] = devRefs[field];
  }
  devInvocation.budgetReservationId = ' malformed';
  await assert.rejects(verify(), /Invalid invocation budget references/);
  devInvocation.budgetReservationId = devRefs.budgetReservationId;
  await assert.rejects(verifyRound(client, { ...args, jobId: '../jobs' }, () => assert.fail()), /Invalid Evolve/);
  await assert.rejects(verify({ trainDir: dev.directory, developmentDir: train.directory }), /training mismatch/);
  for (const [target, key, invalid] of [
    [server.config, 'pinned_ontology', 'other'], [detail, 'team_id', null],
    [detail, 'foundry_mcp_server_id', randomUUID()], [detail, 'target_kind', 'agent_behavior'],
    [detail, 'rounds', [round, round]], [detail, 'baseline_model_artifact_id', artifactId],
    [detail, 'inference_compute_endpoint_id', dev.policy.endpointId],
    [detail, 'training_compute_endpoint_id', randomUUID()], [detail, 'holdout_eval_compute_endpoint_id', randomUUID()],
    [round, 'round_state', 'holdout_evaluating'], [round, 'round_number', 2], [round, 'job_id', randomUUID()],
    [round, 'tenant_id', randomUUID()], [round, 'training_invocation_id', randomUUID()],
    [round, 'holdout_invocation_id', randomUUID()], [round, 'training_run_id', 'other'],
    [round, 'hyperparams_json', { learningRate: 0.02 }], [round, 'model_artifact_digest', sha('other')],
    [config, 'training_snapshot_digest', sha('other')], [config, 'holdout_split_name', 'sealed_holdout'],
    [config, 'holdout_snapshot_digest', sha('other')], [config, 'min_samples', 1],
    [training.objects.ResearchPlanVersion, 'approvalState', 'proposed'],
    [development.objects.ComputeLease, 'requestId', sha('unbound')],
    [development.services.get_compute_invocation, 'inputDigest', sha('wrong input')],
    [artifact, 'artifactDigest', sha('wrong artifact')],
  ]) {
    const original = target[key];
    target[key] = invalid;
    await assert.rejects(verify(), { name: 'Error' }, key);
    target[key] = original;
  }
});
