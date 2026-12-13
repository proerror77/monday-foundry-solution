import assert from 'node:assert/strict';
import test from 'node:test';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { inspectCompute } from '../scripts/check-evolve-compute.mjs';

function inventory() {
  const config = {
    pinned_ontology: 'MondayV2', pinned_organization_id: 'monday',
    endpoint: 'https://example.invalid/mcp', auth_secret_ref: 'vault:reader',
  };
  const server = {
    id: 'reader', team_id: 'research', status: 'active', transport: 'streamable_http', config,
    tool_allowlist: ['ontology_list_training_runs', 'ontology_list_compute_endpoints', 'ontology_list_model_artifacts'],
  };
  const checks = { auth_secret_resolved: true, endpoint_reachable: true, pinned_ontology: 'MondayV2' };
  const lease = { leaseId: 'lease', studyRef: 'study', state: 'Authorized', expiresAt: '2027-01-01T00:00:00Z' };
  const input = {
    now: Date.parse('2026-12-01T00:00:00Z'), teamId: 'research', serverId: 'reader',
    targets: { training: 'train', evaluation: 'eval', inference: 'infer', study: 'study', lease: 'lease' },
    readAgents(path) {
      if (path === '/api/teams/research/mcp-servers') return [server];
      assert.equal(path, '/api/teams/research/mcp-servers/reader/health');
      return { healthy: true, checks };
    },
    foundry: {
      base: 'https://example.invalid',
      service(name) {
        assert.equal(name, 'list_compute_endpoints');
        return { items: ['train', 'eval', 'infer'].map(id => ({
          id, status: 'active', kind: id === 'train' ? 'optimizer' : 'ml_model', secretRef: 'private',
        })) };
      },
      query({ type, cursor }) {
        assert.equal(type, 'ComputeLease');
        if (!cursor) return { items: [{ properties: { ...lease, state: 'Released' } }], cursor: 'next' };
        return { items: [{ properties: lease }] };
      },
    },
  };
  return { input, config, checks, server, lease };
}

test('inspects paginated leases and returns only public endpoint identity fields', async () => {
  const { input } = inventory();
  const report = await inspectCompute(input);
  assert.deepEqual(report.issues, []);
  assert.deepEqual(report.leaseStates, { Released: 1, Authorized: 1 });
  assert.doesNotMatch(JSON.stringify(report), /private|vault:/);
});

test('rejects an unrelated namespace, an expanded tool set or unresolved Vault access', async () => {
  for (const change of [
    h => { h.config.pinned_ontology = 'AnotherOntology'; },
    h => { h.server.tool_allowlist.push('ontology_invoke_compute_endpoint'); },
    h => { h.checks.auth_secret_resolved = false; },
  ]) {
    const h = inventory();
    change(h);
    await assert.rejects(inspectCompute(h.input), /reader|connection/);
  }
});

test('requires distinct endpoints and a current lease for the requested study', async () => {
  const { input, lease } = inventory();
  input.targets.training = 'infer';
  input.targets.evaluation = 'infer';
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
