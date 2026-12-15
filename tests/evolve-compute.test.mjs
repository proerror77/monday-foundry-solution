import assert from 'node:assert/strict';
import test from 'node:test';
import { createHash, randomUUID } from 'node:crypto';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { foundryComputeEndpointRid } from '@mdn-foundry/engine/packages/core/rid.js';
import { registerComputeEndpointSchema, probeComputeEndpointSchema } from '@mdn-foundry/engine/packages/runtime/compute-registry.js';
import { inferenceSpec } from '../research-pipeline/inference.mjs';
import { inferenceCommand } from '../research-pipeline/research.mjs';
import { createServer } from 'node:http';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { inspectCompute } from '../scripts/check-evolve-compute.mjs';

function healthFor(server) {
  return {
    healthy: true, server_id: server.id, team_id: server.team_id, status: server.status,
    checks: {
      auth_secret_resolved: true, endpoint_reachable: true, transport: server.transport,
      pinned_ontology: server.config.pinned_ontology, pinned_organization_id: server.config.pinned_organization_id,
      tool_allowlist_count: server.tool_allowlist.length,
    },
  };
}

function inferenceEndpoint(spec = inferenceSpec(18123)) {
  const id = randomUUID();
  return {
    ...registerComputeEndpointSchema.parse(spec), id, rid: foundryComputeEndpointRid(id),
    status: 'active', owner: 'org:monday', ontology: 'MondayV2', activeModelBinding: null,
    reloadUrl: null, reloadTimeoutMs: null, configDigest: digest({ ontology: 'MondayV2', ...spec }),
  };
}

function inventory() {
  const config = {
    pinned_ontology: 'MondayV2', pinned_organization_id: 'monday',
    endpoint: 'https://example.invalid/mcp', auth_secret_ref: 'vault:reader',
  };
  const server = {
    id: 'reader', team_id: 'research', status: 'active', transport: 'streamable_http', config,
    tool_allowlist: ['ontology_list_training_runs', 'ontology_list_compute_endpoints', 'ontology_list_model_artifacts'],
  };
  const health = healthFor(server);
  const lease = { leaseId: 'lease', studyRef: 'study', state: 'Authorized', expiresAt: '2027-01-01T00:00:00Z' };
  const endpoints = ['train', 'eval'].map(id => ({
    id, name: id, rid: 'rid.' + id, ontology: 'MondayV2', executionMode: 'sync', configDigest: 'a'.repeat(64),
    status: 'active', kind: id === 'train' ? 'optimizer' : 'ml_model', secretRef: 'private',
    activeModelBinding: null, boundFunctions: [],
  }));
  endpoints.push(inferenceEndpoint());
  const input = {
    now: Date.parse('2026-12-01T00:00:00Z'), teamId: 'research', serverId: 'reader',
    targets: { training: 'train', evaluation: 'eval', inference: endpoints[2].id, study: 'study', lease: 'lease' },
    readAgents(path) {
      if (path === '/api/teams/research/mcp-servers') return [server];
      assert.equal(path, '/api/teams/research/mcp-servers/reader/health');
      return health;
    },
    foundry: {
      base: 'https://example.invalid',
      service(name) {
        assert.equal(name, 'list_compute_endpoints');
        return { items: endpoints };
      },
      query({ type, cursor }) {
        assert.equal(type, 'ComputeLease');
        if (!cursor) return { items: [{ properties: { ...lease, state: 'Released' } }], cursor: 'next' };
        return { items: [{ properties: lease }] };
      },
    },
  };
  return { input, config, health, server, lease, endpoints };
}

test('inspects paginated leases and returns only public endpoint identity fields', async () => {
  const { input } = inventory();
  const report = await inspectCompute(input);
  assert.deepEqual(report.issues, []);
  assert.equal(report.trainingEvidence, 'not_checked');
  assert.equal(report.executionConnection, 'not_checked');
  assert.deepEqual(report.leaseStates, { Released: 1, Authorized: 1 });
  assert.doesNotMatch(JSON.stringify(report), /private|vault:/);
});

test('rejects an unrelated namespace, an expanded tool set or unresolved Vault access', async () => {
  for (const change of [
    h => { h.config.pinned_ontology = 'AnotherOntology'; },
    h => { h.server.tool_allowlist.push('ontology_invoke_compute_endpoint'); },
    h => { h.health.checks.auth_secret_resolved = false; },
  ]) {
    const h = inventory();
    change(h);
    await assert.rejects(inspectCompute(h.input), /reader|connection/);
  }
});

function withExecution() {
  const { input, server } = inventory();
  const execution = {
    ...server, id: 'execution', config: { ...server.config, auth_secret_ref: 'vault:execution' },
    tool_allowlist: [
      'ontology_list_compute_endpoints', 'ontology_invoke_compute_endpoint', 'ontology_get_compute_invocation',
      'ontology_reconcile_compute_invocation', 'ontology_register_training_run', 'ontology_complete_training_run',
      'ontology_get_training_run', 'ontology_register_model_artifact', 'ontology_get_model_artifact',
      'ontology_create_candidate_bundle', 'ontology_record_bundle_evaluation',
    ],
  };
  const servers = [server, execution];
  const health = healthFor(execution);
  const read = input.readAgents;
  input.executionServerId = execution.id;
  input.readAgents = path => {
    if (path === '/api/teams/research/mcp-servers') return servers;
    if (path === '/api/teams/research/mcp-servers/execution/health') return health;
    return read(path);
  };
  return { input, servers, execution, health };
}

test('checks the native compute_ml profile with or without the optional probe', async () => {
  const { input, execution, health } = withExecution();
  for (const probe of [false, true]) {
    if (probe) execution.tool_allowlist.push('ontology_probe_compute_endpoint');
    health.checks.tool_allowlist_count = execution.tool_allowlist.length;
    const report = await inspectCompute(input);
    assert.equal(report.executionConnection, 'verified');
    assert.equal(report.trainingEvidence, 'not_checked');
    assert.doesNotMatch(JSON.stringify(report), /vault:|example.invalid|ontology_invoke/);
  }
});

test('both Agents connections require health records matching the listed server', async () => {
  for (const fixture of [inventory, withExecution]) {
    for (const mutate of [
      h => { h.server_id = 'other'; },
      h => { h.team_id = 'other'; },
      h => { h.status = 'disabled'; },
      h => { h.checks.pinned_organization_id = 'other'; },
      h => { h.checks.transport = 'stdio'; },
      h => { h.checks.tool_allowlist_count++; },
      h => { delete h.checks.pinned_organization_id; },
    ]) {
      const { input, health } = fixture();
      mutate(health);
      await assert.rejects(inspectCompute(input), /connection/);
    }
  }
});

test('refuses ambiguous, unpinned, unhealthy and overprivileged Agents execution connections', async () => {
  for (const change of [
    h => { h.input.executionServerId = 'reader'; },
    h => { h.servers.push(h.execution); },
    h => { h.execution.team_id = 'other'; },
    h => { h.execution.config.endpoint = 'https://other.invalid/mcp'; },
    h => { h.execution.config.pinned_organization_id = 'other'; },
    h => { h.execution.config.auth_secret_ref = 'vault:'; },
    h => { h.execution.tool_allowlist.pop(); },
    h => { h.execution.tool_allowlist[0] = h.execution.tool_allowlist[1]; },
    h => { h.execution.tool_allowlist.push('ontology_bind_endpoint_model'); },
    h => { h.execution.tool_allowlist.push('ontology_evaluate_bundle_gate'); },
    h => { h.execution.tool_allowlist.push('ontology_probe_compute_endpoint', 'ontology_probe_compute_endpoint'); },
    h => { h.health.checks.endpoint_reachable = false; },
  ]) {
    const h = withExecution();
    change(h);
    await assert.rejects(inspectCompute(h.input), /connection/);
  }
});

test('both inventory entry points verify the selected execution server without invoking compute', t => {
  const dir = mkdtempSync(join(tmpdir(), 'agents-inventory-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const { servers, health } = withExecution();
  const reader = join(dir, 'site-read');
  writeFileSync(reader, `#!/bin/sh
case "$1" in
  /api/teams/research/mcp-servers) echo '${JSON.stringify(servers)}' ;;
  /api/teams/research/mcp-servers/reader/health) echo '${JSON.stringify(healthFor(servers[0]))}' ;;
  /api/teams/research/mcp-servers/execution/health) echo '${JSON.stringify(health)}' ;;
  *) exit 1 ;;
esac
`, { mode: 0o700 });
  const token = join(dir, 'token');
  writeFileSync(token, 'fixture');
  const stub = `globalThis.fetch = async url => {
    if (!['/ontology/services/list_compute_endpoints', '/ontology/query'].includes(new URL(url).pathname)) throw Error();
    return Response.json({ items: [] });
  };`;
  const env = { MDN_AGENTS_SITE_READ: reader, MONDAY_EVOLVE_SERVER_ID: 'execution',
    FOUNDRY_URL: 'https://example.invalid', FOUNDRY_RESEARCH_TOKEN_FILE: token };
  for (const args of [['scripts/check-evolve-compute.mjs'], ['research-pipeline/research.mjs', 'inventory']]) {
    const result = spawnSync(process.execPath, ['--import', 'data:text/javascript,' + encodeURIComponent(stub),
      ...args, 'research', 'reader'], { encoding: 'utf8', env });
    assert.equal(result.status, 2, result.stderr);
    const report = JSON.parse(result.stdout);
    assert.equal(report.executionConnection, 'verified');
    assert.ok(report.issues.includes('authorized_study_lease_required'));
  }
});

test('requires distinct endpoints and a current lease for the requested study', async () => {
  const { input, lease } = inventory();
  input.targets.training = input.targets.inference;
  input.targets.evaluation = input.targets.inference;
  lease.studyRef = 'other';
  assert.deepEqual((await inspectCompute(input)).issues,
    ['training_unavailable', 'inference_shared_endpoint', 'authorized_study_lease_required']);
  lease.studyRef = 'study';
  lease.expiresAt = '2026-12-01T00:00:00Z';
  assert.ok((await inspectCompute(input)).issues.includes('authorized_study_lease_required'));
});

test('a capped endpoint page cannot establish that the requested endpoint is absent', async () => {
  const { input } = inventory();
  const original = input.foundry.service;
  input.foundry.service = (name, query) => {
    assert.equal(query.status, 'active');
    assert.equal(query.limit, 200);
    if (query.kind !== 'gpu_compute') return original(name);
    return { items: Array.from({ length: query.limit }, (_, i) => ({
      id: 'gpu-' + i, kind: query.kind, status: 'active',
    })) };
  };
  input.targets.training = 'outside-page';
  const report = await inspectCompute(input);
  assert.deepEqual(report.truncatedKinds, ['gpu_compute']);
  assert.deepEqual(report.issues, ['training_inventory_incomplete']);
});

test('both installed CLIs enter their main function through release links', t => {
  const dir = mkdtempSync(join(tmpdir(), 'evolve-links-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  symlinkSync(resolve('scripts'), join(dir, 'current'), 'dir');
  symlinkSync(resolve('research-pipeline/evolve_registry.mjs'), join(dir, 'registry.mjs'));
  writeFileSync(join(dir, 'reader'), 'test-only');
  for (const script of ['current/check-evolve-compute.mjs', 'registry.mjs']) {
    const result = spawnSync(process.execPath, [join(dir, script)], {
      encoding: 'utf8', env: { FOUNDRY_RESEARCH_TOKEN_FILE: join(dir, 'reader') },
    });
    assert.equal(result.status, 1);
    assert.match(result.stderr, /Inventory unavailable|Expected serve DIR/);
  }
});

test('a GPU verification adapter and a bound strategy scorer cannot satisfy the research inventory', async () => {
  const { input, endpoints } = inventory();
  Object.assign(endpoints[0], { kind: 'gpu_compute', executionMode: 'async_callback' });
  endpoints[1].boundFunctions.push('privateScoringFunction');
  endpoints[2].activeModelBinding = { modelName: 'privateModel' };
  const report = await inspectCompute(input);
  assert.equal(report.trainingEvidence, 'not_checked');
  assert.deepEqual(report.issues, ['training_incompatible_adapter',
    'evaluation_requires_unbound_endpoint', 'inference_requires_unbound_endpoint']);
  assert.doesNotMatch(JSON.stringify(report), /private/);
  delete endpoints[1].boundFunctions;
  delete endpoints[2].activeModelBinding;
  assert.deepEqual((await inspectCompute(input)).issues, report.issues);
});

test('a partial historical attempt selection fails closed', async () => {
  const { input } = inventory();
  input.targets.artifactId = 'registered-weights';
  assert.deepEqual((await inspectCompute(input)).issues, ['training_evidence_incomplete']);
});

test('historical proof binds a prior training attempt to this study, worker, dataset and endpoint', async t => {
  const { input, endpoints } = inventory();
  const dir = mkdtempSync(join(tmpdir(), 'training-proof-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  Object.assign(input.targets, { attemptDirectory: dir, artifactId: 'model' });
  const sha = bytes => createHash('sha256').update(bytes).digest('hex');
  const snapshot = sha('training-snapshot');
  const trained = {
    op: 'train', trainingRunId: 'run', modelName: 'dlrl_dqn_v1', targetVersion: 'v1',
    trainingSplitName: 'train', datasetSnapshotDigest: snapshot, hyperparameters: { learningRate: 0.01 },
  };
  const policy = {
    op: 'train', trainingStages: ['supervised_return', 'offline_dqn'], input: trained, studyId: 'study', leaseId: 'prior-lease', planVersionId: 'plan',
    endpointId: 'train', endpointName: 'train', endpointRid: 'rid.train', endpointConfigDigest: endpoints[0].configDigest,
    attemptId: 'attempt', idempotencyKey: 'request', costUsd: 1, expiresAt: input.now / 1000,
    snapshotDigest: snapshot, datasetVersionId: 'snapshot', release: sha('release'), startMs: 1, endMs: 2, sealedFromMs: 3,
  };
  const result = {
    artifactDigest: sha('model-bytes'), artifactUri: 'file:///private', datasetSnapshotDigest: snapshot, trainingCostUsd: 1,
  };
  writeFileSync(join(dir, result.artifactDigest), 'model-bytes');
  writeFileSync(join(dir, 'admission.json'), JSON.stringify(policy));
  writeFileSync(join(dir, 'receipt.json'), JSON.stringify({
    studyId: 'study', planVersionId: 'plan', leaseId: 'prior-lease', attemptId: 'attempt',
    trainingStages: policy.trainingStages, evolveJobId: null, trainingRunId: 'run', invocationId: 'invocation', result,
  }));
  const records = {
    ResearchPlanVersion: {
      planVersionId: 'plan', studyRef: 'study', budgetRef: 'budget', approvalState: 'approved', proposedBy: 'a', approvedBy: 'b',
      dependencies: JSON.stringify({ trainingStages: policy.trainingStages }),
      datasetVersionRefs: ['snapshot'], codeDigest: sha(readFileSync('research-pipeline/evolve_endpoint.py')),
    },
    DatasetVersion: { snapshotId: 'snapshot', hash: snapshot },
    ComputeLease: {
      leaseId: 'prior-lease', state: 'Reconciled', studyRef: 'study', budgetRef: 'budget', requestId: digest(policy),
      expiresAt: new Date(input.now).toISOString(), allocationReceiptRef: 'allocation',
    },
  };
  const registry = {
    get_compute_invocation: {
      ontology: 'MondayV2', id: 'invocation', status: 'succeeded', completedAt: new Date(input.now).toISOString(),
      endpointId: 'train', endpointRid: 'rid.train', endpointConfigDigest: policy.endpointConfigDigest,
      idempotencyKey: 'request', inputDigest: digest(trained), outputDigest: digest(result), result,
    },
    get_training_run: {
      ontology: 'MondayV2', id: 'run', status: 'succeeded', invocationId: 'invocation', modelName: 'dlrl_dqn_v1',
      targetVersion: 'v1', computeEndpointName: 'train', datasetSnapshotDigest: snapshot, hyperparameters: { learningRate: 0.01 },
    },
    get_model_artifact: {
      ontology: 'MondayV2', id: 'model', modelName: 'dlrl_dqn_v1', modelVersion: 'v1', trainingRunId: 'run',
      artifactDigest: result.artifactDigest, artifactUri: result.artifactUri,
    },
  };
  const { query, service } = input.foundry;
  input.foundry.query = q => q.where ? { items: [{ properties: records[q.type] }] } : query(q);
  input.foundry.service = name => registry[name] ?? service(name);
  const report = await inspectCompute(input);
  assert.deepEqual(report.issues, []);
  assert.equal(report.trainingEvidence, 'verified_attempt');
  assert.doesNotMatch(JSON.stringify(report), /private/);
  for (const [object, key] of [[endpoints[0], 'configDigest'], [records.ResearchPlanVersion, 'studyRef'],
    [records.ResearchPlanVersion, 'codeDigest'], [records.DatasetVersion, 'hash'], [records.ComputeLease, 'budgetRef']]) {
    const value = object[key];
    object[key] = 'different';
    await assert.rejects(inspectCompute(input), /endpoint mismatch|approval|approved/);
    object[key] = value;
  }
  registry.get_training_run.invocationId = null;
  await assert.rejects(inspectCompute(input), /Training provenance mismatch/);
});

test('an async endpoint must declare its exact role and never supplies training proof by itself', async () => {
  const { input, endpoints } = inventory();
  const [training, evaluation] = endpoints;
  Object.assign(training, {
    executionMode: 'async_callback', kind: 'gpu_compute',
    inputSchema: { type: 'object', required:
      ['op', 'trainingRunId', 'datasetSnapshotDigest', 'trainingSplitName', 'hyperparameters'] },
    outputSchema: { type: 'object', required: ['artifactDigest', 'artifactUri', 'trainingCostUsd', 'datasetSnapshotDigest'] },
  });
  Object.assign(evaluation, {
    executionMode: 'async_callback', kind: 'gpu_compute',
    inputSchema: { type: 'object', required:
      ['op', 'modelArtifactDigest', 'holdoutSnapshotDigest', 'holdoutSplitName', 'minSamples'] },
    outputSchema: { type: 'object', required:
      ['modelArtifactDigest', 'holdoutSnapshotDigest', 'sampleCount', 'metrics', 'evalCostUsd'] },
  });
  const report = await inspectCompute(input);
  assert.deepEqual(report.issues, []);
  assert.equal(report.trainingEvidence, 'not_checked');
  training.inputSchema.required.push('evolveJobId');
  evaluation.inputSchema.required.push('evolveJobId');
  assert.deepEqual((await inspectCompute(input)).issues, ['training_incompatible_adapter', 'evaluation_incompatible_adapter']);
  training.inputSchema.required.pop();
  evaluation.inputSchema.required.pop();
  training.outputSchema.additionalProperties = false;
  assert.deepEqual((await inspectCompute(input)).issues, ['training_incompatible_adapter']);
  delete training.outputSchema.additionalProperties;
  [input.targets.training, input.targets.evaluation] = [input.targets.evaluation, input.targets.training];
  assert.deepEqual((await inspectCompute(input)).issues, ['training_incompatible_adapter', 'evaluation_incompatible_adapter']);
});

function inferenceRegistry() {
  const state = {
    writes: 0, items: [], resources: { ontology: 'MondayV2', owner: 'org:monday', ontologyRelease: 'b'.repeat(64) },
    env: { MONDAY_INFERENCE_PORT: '18123', MONDAY_ONTOLOGY_RELEASE: 'b'.repeat(64) },
  };
  state.reader = {
    async service(name, input) {
      if (name === 'list_resources') return state.resources;
      if (name === 'list_compute_endpoints') {
        assert.deepEqual(input, { name: 'monday-research-inference', limit: 2 });
        return { items: state.items };
      }
      assert.equal(name, 'probe_compute_endpoint');
      const [ep] = state.items;
      assert.deepEqual(probeComputeEndpointSchema.parse(input), { endpointId: ep.id });
      return { endpointId: ep.id, endpointRid: ep.rid, healthUrl: ep.healthUrl,
        reachable: true, healthy: true, digestParity: 'unbound', activeBindingId: null,
        responseBody: { healthy: true, ontologyRelease: state.resources.ontologyRelease },
        expectedArtifactDigest: null, reportedArtifactDigest: null, ...state.probe };
    },
  };
  state.writer = {
    async service(name, input) {
      if (name !== 'register_compute_endpoint') return state.reader.service(name, input);
      state.writes++;
      const ep = inferenceEndpoint(input);
      if (!state.uncommitted) state.items.push(ep);
      if (state.lostResponse) throw new Error('lost response');
      return ep;
    },
  };
  state.command = mode => inferenceCommand(mode, state.reader, mode === 'register' ? state.writer : undefined, state.env);
  return state;
}

test('register once, independently verify an ambiguous write and probe the unbound Registry identity', async () => {
  for (const lostResponse of [false, true]) {
    const state = inferenceRegistry();
    state.lostResponse = lostResponse;
    const receipt = await state.command('register');
    const [ep] = state.items;
    assert.deepEqual(receipt, { id: ep.id, rid: ep.rid, configDigest: ep.configDigest, release: state.resources.ontologyRelease });
    assert.deepEqual(await state.command('register'), receipt);
    assert.equal(state.writes, 1);
    assert.equal(ep.endpointUrl, 'http://127.0.0.1:18123/predict');
    assert.deepEqual(ep.boundFunctions, []);
    assert.equal(ep.secretRef, 'monday-research-inference-v1');
    Object.assign(state.env, { MONDAY_RESEARCH_INFERENCE_ENDPOINT_ID: ep.id, MONDAY_INFERENCE_ENDPOINT_RID: ep.rid });
    assert.deepEqual(await state.command('serve'), receipt);
    assert.deepEqual(await state.command('probe'), { ...receipt, healthy: true, digestParity: 'unbound' });
    for (const probe of [{ healthy: false }, { reachable: false }, { endpointRid: 'other' }, { endpointId: randomUUID() },
      { activeBindingId: 'bound' }, { digestParity: 'matched' }, { reportedArtifactDigest: 'a'.repeat(64) }]) {
      state.probe = probe;
      await assert.rejects(state.command('probe'), /Unhealthy or bound/);
    }
    state.env.MONDAY_RESEARCH_INFERENCE_ENDPOINT_ID = randomUUID();
    await assert.rejects(state.command('probe'), /identity mismatch/);
  }
});

test('probe checks the serving release even when Foundry redacts the health body', async t => {
  const state = inferenceRegistry();
  const token = randomUUID();
  const dir = mkdtempSync(join(tmpdir(), 'inference-health-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, 'token');
  writeFileSync(path, token + '\n', { mode: 0o600 });
  const healthy = { healthy: true, ontologyRelease: state.resources.ontologyRelease };
  let response = healthy, status = 200;
  const calls = [];
  const server = createServer((req, res) => {
    calls.push([req.method, req.url, req.headers.authorization === 'Bearer ' + token,
      req.headers['x-mdn-ontology'], req.headers['x-mdn-compute-endpoint-rid']]);
    res.writeHead(status, { 'content-type': 'application/json', location: '/redirect' });
    res.end(JSON.stringify(response));
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  const port = server.address().port;
  const ep = inferenceEndpoint(inferenceSpec(port));
  state.items = [ep];
  Object.assign(state.env, { MONDAY_INFERENCE_PORT: String(port),
    MONDAY_RESEARCH_INFERENCE_ENDPOINT_ID: ep.id, MONDAY_INFERENCE_ENDPOINT_RID: ep.rid });
  state.probe = { responseBody: null };
  const blocked = () => assert.rejects(state.command('probe'), /Inference release not confirmed/);
  await blocked();
  state.env.MONDAY_INFERENCE_TOKEN_FILE = path;
  const invalid = [{ healthy: true }, { ...healthy, healthy: false }, { ...healthy, ontologyRelease: 'a'.repeat(64) }];
  for (const responseBody of invalid) {
    state.probe = { responseBody };
    await blocked();
  }
  assert.deepEqual(calls, []);
  for (const responseBody of [null, undefined]) {
    state.probe = { responseBody };
    assert.equal((await state.command('probe')).release, healthy.ontologyRelease);
    assert.deepEqual(calls.pop(), ['GET', '/health', true, 'MondayV2', ep.rid]);
  }
  for (response of invalid) await blocked();
  response = healthy;
  for (status of [503, 302]) await blocked();
  assert.equal(calls.length, invalid.length + 2);
  assert.equal(state.writes, 0);
});

test('release or endpoint drift never rewrites an existing Registry entry', async () => {
  const state = inferenceRegistry();
  state.resources.owner = 'org:other';
  await assert.rejects(state.command('register'), /release mismatch/);
  state.resources.owner = 'org:monday';
  state.resources.ontologyRelease = 'a'.repeat(64);
  await assert.rejects(state.command('register'), /release mismatch/);
  state.resources.ontologyRelease = state.env.MONDAY_ONTOLOGY_RELEASE;
  state.items = [inferenceEndpoint(), inferenceEndpoint()];
  await assert.rejects(state.command('register'), /Ambiguous/);
  state.items = [inferenceEndpoint(inferenceSpec(18124))];
  await assert.rejects(state.command('register'), /drift/);
  assert.equal(state.writes, 0);
  state.items = [];
  state.lostResponse = state.uncommitted = true;
  await assert.rejects(state.command('register'), /not confirmed/);
  assert.equal(state.writes, 1);
});

test('identity, schema, authentication or configuration drift blocks inventory and registration', async () => {
  for (const invalid of [
    { kind: 'optimizer' }, { name: 'strategy-scorer' }, { authPrefix: '' }, { version: '2.0.0' },
    { inputSchema: { type: 'object' } }, { outputSchema: { type: 'object' } }, { secretRef: 'other' },
    { endpointUrl: 'http://other.invalid/predict' }, { reloadUrl: 'http://127.0.0.1:18123/reload' },
    { configDigest: 'f'.repeat(64) }, { status: 'disabled' }, { activeModelBinding: { id: 'bound' } },
  ]) {
    const { input, endpoints } = inventory();
    const registry = inferenceRegistry();
    registry.items = [Object.assign(endpoints[2], invalid)];
    assert.match((await inspectCompute(input)).issues[0], /^inference_/);
    await assert.rejects(registry.command('register'), /drift/);
    assert.equal(registry.writes, 0);
  }
});
