import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { chmod, mkdtemp, realpath, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { foundryComputeEndpointRid } from '@mdn-foundry/engine/packages/core/rid.js';
import { registerComputeEndpointSchema } from '@mdn-foundry/engine/packages/runtime/compute-registry.js';
import { inferenceServer, inferenceSpec } from '../research-pipeline/inference.mjs';
import { sha } from '../research-pipeline/research_outputs.mjs';

const models = JSON.parse(execFileSync('python3', ['-I', '-c', `
import json, runpy
from uuid import uuid4
fit = runpy.run_path('research-pipeline/evolve_endpoint.py')['fit']
def train(alpha):
    policy = {'input': {'trainingRunId': str(uuid4()), 'hyperparameters': {'alpha': alpha}},
              'feature': 'signal', 'endMs': 1000, 'snapshotDigest': 'c'*64,
              'artifactPrefix': 'model:example', 'costUsd': 0}
    result, raw = fit([(-1,-12),(0,0),(1,12)], policy)
    return [result, raw.decode()]
print(json.dumps([train(1), train(2)]))
`]));

async function fixture(t) {
  const directory = await realpath(await mkdtemp(join(tmpdir(), 'research-models-')));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const id = randomUUID(), rid = foundryComputeEndpointRid(id), token = randomUUID(), release = sha('release');
  const ontology = 'MondayV2';
  const resources = { ontology, owner: 'org:monday', ontologyRelease: release };
  const records = [], calls = [];
  const client = {
    async service(name, args) {
      calls.push(name);
      if (name === 'list_resources') {
        assert.deepEqual(args, { limit: 1 });
        return resources;
      }
      if (name === 'list_compute_endpoints') return { items: [endpoint] };
      if (name === 'get_compute_invocation') return records.find(row => row.id === args.invocationId);
      if (name === 'get_model_artifact') return records.find(row => row.id === args.artifactId);
      if (name === 'get_training_run') return records.find(row => row.id === args.trainingRunId);
      throw Error('Unexpected service');
    },
  };
  const options = { client, endpointId: id, directory, release, token, port: 0, now: () => 100000 };
  const server = await inferenceServer(options);
  t.after(() => server.close());
  const spec = inferenceSpec(server.address().port);
  const endpoint = { ...spec, id, rid, ontology, owner: resources.owner, activeModelBinding: null, status: 'active', reloadUrl: null,
    reloadTimeoutMs: null, requireVerifiedReload: false, configDigest: digest({ ontology, ...spec }) };
  const { classification } = endpoint;
  const base = 'http://127.0.0.1:' + server.address().port;
  const headers = { authorization: 'Bearer ' + token, 'content-type': 'application/json',
    'x-mdn-ontology': ontology, 'x-mdn-compute-endpoint-rid': rid };

  async function attempt(index = 0, alter) {
    let [result, raw] = structuredClone(models[index]);
    if (alter) {
      raw = JSON.stringify(alter(JSON.parse(raw)));
      result.artifactDigest = sha(raw);
    }
    const bytes = JSON.parse(raw);
    const path = join(directory, result.artifactDigest);
    await writeFile(path, raw);
    const model = { id: randomUUID(), ontology, classification, modelName: 'fixture', modelVersion: 'v' + index,
      trainingRunId: bytes.trainingRunId, artifactDigest: result.artifactDigest, artifactUri: result.artifactUri,
      artifactKind: 'weights_bundle' };
    const training = { id: bytes.trainingRunId, ontology, classification, status: 'succeeded', modelName: model.modelName,
      targetVersion: model.modelVersion, invocationId: randomUUID(), datasetSnapshotDigest: bytes.trainingSnapshot,
      hyperparameters: { alpha: bytes.alpha } };
    const trained = { id: training.invocationId, ontology, classification, status: 'succeeded',
      completedAt: new Date().toISOString(), result, outputDigest: digest(result) };
    const input = { op: 'predict', modelArtifactId: model.id, modelArtifactDigest: result.artifactDigest,
      feature: 'signal', signal: 2, availableMs: 1500, decisionMs: 2000 };
    const invocationId = randomUUID();
    const body = { ontology, ontologyRelease: release, endpointRid: rid, invocationId,
      executionMode: 'sync', functionName: null, input };
    const pending = { id: invocationId, invocationId, ontology, classification, status: 'pending',
      endpointId: id, endpointRid: rid, inputDigest: digest(input), endpointConfigDigest: endpoint.configDigest,
      modelBindingId: null, modelArtifactDigest: null, functionName: null };
    records.push(model, training, trained, pending);
    const post = (overrides = {}) => fetch(base + '/predict', { method: 'POST', body: JSON.stringify(body),
      headers: { ...headers, 'x-mdn-compute-invocation-id': invocationId, ...overrides } });
    return { path, input, body, model, training, trained, pending, post };
  }
  return { options, base, headers, calls, endpoint, attempt, resources, server };
}

test('one authenticated, unbound Foundry endpoint serves two native Ridge versions by digest', async t => {
  const h = await fixture(t);
  registerComputeEndpointSchema.parse(inferenceSpec(9001));
  const health = await fetch(h.base + '/health', { headers: h.headers });
  assert.equal(health.status, 200);
  assert.deepEqual(await health.json(), { healthy: true, ontologyRelease: h.options.release });
  assert.equal((await fetch(h.base + '/health')).status, 403);
  assert.deepEqual(h.calls, ['list_resources']);
  for (const [i, prediction] of [16, 12].entries()) {
    const { post, model } = await h.attempt(i);
    const response = await post();
    assert.equal(response.status, 200);
    assert.equal(response.headers.get('x-mdn-served-model-digest'), model.artifactDigest);
    assert.deepEqual(await response.json(), { modelArtifactId: model.id, modelArtifactDigest: model.artifactDigest, prediction });
  }
});

async function refused(response) {
  assert.equal(response.status, 422);
  assert.equal(response.headers.get('x-mdn-served-model-digest'), null);
  assert.deepEqual(await response.json(), { error: 'Research prediction unavailable' });
}

test('stale, missing or unavailable release and wrong scope block health and prediction before model reads', async t => {
  const h = await fixture(t);
  const { post } = await h.attempt();
  const service = h.options.client.service;
  for (const invalid of [{ ontologyRelease: sha('new') }, { ontologyRelease: undefined },
    { ontology: 'Monday' }, { owner: 'org:other' }, null]) {
    h.options.client.service = async (name, args) => {
      const record = await service(name, args);
      if (name !== 'list_resources') return record;
      if (!invalid) throw new Error('Registry unavailable');
      return { ...record, ...invalid };
    };
    h.calls.length = 0;
    const health = await fetch(h.base + '/health', { headers: h.headers });
    assert.equal(health.status, 503);
    assert.deepEqual(await health.json(), { healthy: false });
    await refused(await post());
    assert.deepEqual(h.calls, ['list_resources', 'list_resources']);
  }
});

test('a release change during prediction suppresses the result and served digest', async t => {
  const h = await fixture(t);
  const { post } = await h.attempt();
  const service = h.options.client.service;
  h.options.client.service = async (name, args) => {
    const record = await service(name, args);
    if (name === 'get_training_run') h.resources.ontologyRelease = sha('new');
    return record;
  };
  await refused(await post());
  assert.equal(h.calls.at(-1), 'list_resources');
  assert.equal(h.calls.filter(name => name === 'list_resources').length, 2);
});

test('a new release requires an explicit restart and refuses the old envelope', async t => {
  const h = await fixture(t);
  const { post, body } = await h.attempt();
  const next = sha('next');
  h.resources.ontologyRelease = next;
  body.ontologyRelease = next;
  await refused(await post());
  assert.deepEqual(h.calls, []);
  const port = h.server.address().port;
  await new Promise(resolve => h.server.close(resolve));
  const server = await inferenceServer({ ...h.options, port, release: next });
  t.after(() => server.close());
  body.ontologyRelease = h.options.release;
  await refused(await post());
  assert.deepEqual(h.calls, []);
  const health = await fetch(h.base + '/health', { headers: h.headers });
  assert.deepEqual(await health.json(), { healthy: true, ontologyRelease: next });
  body.ontologyRelease = next;
  assert.equal((await post()).status, 200);
});

test('an unverified caller, bound model or mismatched pending request cannot score', async t => {
  const h = await fixture(t);
  const { post, pending, body } = await h.attempt();
  for (const overrides of [{ authorization: 'Bearer invalid' }, { 'x-mdn-ontology': 'other' },
    { 'x-mdn-compute-endpoint-rid': 'other' }]) {
    assert.equal((await post(overrides)).status, 403);
  }
  await refused(await post({ 'x-mdn-compute-invocation-id': randomUUID() }));
  assert.deepEqual(h.calls, []);
  for (const [obj, key, value] of [
    [body, 'ontologyRelease', sha('unknown')], [body, 'functionName', 'strategy'], [body, 'modelName', 'bound'],
    [h.endpoint, 'owner', 'org:other'], [h.endpoint, 'activeModelBinding', {}], [h.endpoint, 'boundFunctions', ['strategy']],
    [pending, 'status', 'succeeded'], [pending, 'inputDigest', sha('changed')], [pending, 'endpointId', randomUUID()],
    [pending, 'endpointConfigDigest', sha('drift')], [pending, 'modelBindingId', randomUUID()],
  ]) {
    const original = obj[key];
    obj[key] = value;
    await refused(await post());
    obj[key] = original;
  }
});

test('rejects extra inputs, forward observations, stale features and invalid lineage', async t => {
  const h = await fixture(t);
  const { post, pending, input, model, training, trained } = await h.attempt();
  for (const [obj, key, value] of [
    [input, 'modelArtifactDigest', '../other'], [input, 'modelArtifactId', '../other'], [input, 'forwardBps', 0],
    [input, 'feature', 'other'], [input, 'signal', '1'], [input, 'signal', Number.MAX_VALUE],
    [input, 'availableMs', 999], [input, 'availableMs', 2100], [input, 'decisionMs', 70000],
    [input, 'decisionMs', 100001], [model, 'trainingRunId', null], [model, 'modelVersion', 'wrong'],
    [model, 'artifactKind', 'container_image'], [model, 'classification', { sensitivity: 'RESTRICTED', compartments: [] }],
    [training, 'status', 'running'], [training, 'invocationId', null], [training, 'datasetSnapshotDigest', sha('other')],
    [trained, 'status', 'failed'], [trained, 'outputDigest', sha('other')],
  ]) {
    const original = obj[key];
    obj[key] = value;
    pending.inputDigest = digest(input);
    await refused(await post());
    if (original === undefined) delete obj[key];
    else obj[key] = original;
  }
});

test('only private, intact, data-only model files are accepted', async t => {
  const h = await fixture(t);
  const { path, post } = await h.attempt();
  await writeFile(path, 'changed');
  await refused(await post());
  await rm(path);
  const other = join(h.options.directory, 'other');
  await writeFile(other, models[0][1]);
  await symlink(other, path);
  await refused(await post());
  const executable = await h.attempt(1, model => ({ ...model, code: 'unsupported' }));
  await refused(await executable.post());
  await chmod(h.options.directory, 0o755);
  await assert.rejects(inferenceServer(h.options), /private model directory/);
});
