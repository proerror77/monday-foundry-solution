import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, writeFile, readFile, rm, access } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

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
  const server = spawn('python3', ['research-pipeline/evolve_endpoint.py', directory, '--port', '0'], {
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
  return { directory, post, input };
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
