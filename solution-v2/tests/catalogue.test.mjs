// The resource catalogue: what discovery may run, what it makes of the answers, and how the Ontology reads it.
// Every identifier below is made up. Real ones come from discovery on the operator's workstation and stay out of git.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { loadInstallation } from '@mdn-foundry/engine/packages/runtime/installation.js';
import { artifactsV2 } from '../../scripts/build.mjs';
import { plan, register, RELATIONS } from '../package/implementation.mjs';
import { CATALOGUE, CAPABILITIES } from '../resources/catalogue.mjs';
import { DOMAIN_SOURCES } from '../resources/domains.mjs';
import { allowListed, runner } from '../integrations/cli.mjs';
import { aliyunRows } from '../integrations/aliyun.mjs';
import { COLAB, colabRows, discoverColab, parseAccelerators, parseSessions, parseUsage, parseWhoami } from '../integrations/colab.mjs';
import { discoverAndSync, fixtureExec } from '../integrations/discover.mjs';
import { GCLOUD, discoverGcp, gcpRows } from '../integrations/gcp.mjs';
import { buildWriteRunSql, reconcileDiscoveryRun, validateCatalogueRows } from '../integrations/inventory.mjs';
import { catalogueQueryFor } from '../integrations/sync.mjs';
import { document, KEYS } from '../ontology/index.mjs';
import { validator } from '@mdn-foundry/engine/packages/ontology/model.js';
import { externalKey } from '../ontology/define.mjs';

const model = new Ontology(document);
const AT = '2026-12-04T06:00:00.000Z';
const ACTIVE = 'someone@example.com';
const BILLING = '000000-AAAAAA-111111';
const PROJECT = 'example-lab-2026';
const url = path => `https://www.googleapis.com/compute/v1/projects/${PROJECT}/${path}`;

const gcp = {
  version: { 'Google Cloud SDK': '550.0.0' },
  active: [{ account: ACTIVE, status: 'ACTIVE' }],
  project: { projectId: PROJECT, projectNumber: '123456789012', name: 'Example Lab', lifecycleState: 'ACTIVE' },
  billing: { billingAccountName: `billingAccounts/${BILLING}`, billingEnabled: true, projectId: PROJECT },
  billingAccount: { name: `billingAccounts/${BILLING}`, displayName: 'Example billing', open: true },
  iam: { bindings: [{ role: 'roles/owner', members: [`user:${ACTIVE}`] }, { role: 'roles/editor', members: ['user:other@example.com'] }] },
  instances: [
    {
      id: '1111111111111111111', name: 'lab', status: 'TERMINATED', zone: url('zones/asia-northeast1-b'),
      machineType: url('zones/asia-northeast1-b/machineTypes/e2-standard-8'), scheduling: { provisioningModel: 'SPOT' },
      labels: { role: 'research' }, networkInterfaces: [{ networkIP: '10.0.0.2', accessConfigs: [{ natIP: '203.0.113.7' }] }],
    },
    {
      id: '2222222222222222222', name: 'collector', status: 'RUNNING', zone: url('zones/asia-northeast1-b'),
      machineType: url('zones/asia-northeast1-b/machineTypes/e2-medium'), scheduling: { provisioningModel: 'STANDARD' },
      labels: { env: 'production', role: 'collector' },
    },
  ],
  buckets: [{ name: 'example-research', location: 'US-CENTRAL1', storage_url: 'gs://example-research/' }],
  regions: [{
    describe: {
      name: 'asia-northeast1', status: 'UP', zones: [url('zones/asia-northeast1-a'), url('zones/asia-northeast1-b')],
      quotas: [{ metric: 'CPUS', limit: 100, usage: 3 }, { metric: 'NVIDIA_L4_GPUS', limit: 1, usage: 0 }, { metric: 'DISKS_TOTAL_GB', limit: 4096, usage: 180 }],
    },
    accelerators: [
      { name: 'nvidia-l4', description: 'NVIDIA L4', zone: url('zones/asia-northeast1-b'), maximumCardsPerInstance: 8 },
      { name: 'nvidia-l4', description: 'NVIDIA L4', zone: url('zones/asia-northeast1-a'), maximumCardsPerInstance: 8 },
      { name: 'ct5lp', description: 'TPU v5 lite pod slice', zone: url('zones/asia-northeast1-b') },
    ],
  }],
  projectInfo: { quotas: [{ metric: 'GPUS_ALL_REGIONS', limit: 0, usage: 0 }, { metric: 'CPUS_ALL_REGIONS', limit: 32, usage: 3 }], commonInstanceMetadata: { items: [{ key: 'ssh-keys', value: 'ssh-ed25519 AAAAexample' }] } },
};

const WHOAMI = `Auth provider: adc
Email:         ${ACTIVE}
Audience:      0000.apps.googleusercontent.com
Expires in:    59m
Scopes:
  - email
  - https://www.googleapis.com/auth/cloud-platform
  - https://www.googleapis.com/auth/colaboratory
  - https://www.googleapis.com/auth/userinfo.email
  - openid
`;
const HELP = ` Usage: colab new [OPTIONS]
╭─ Options ─────────────────────────────────────────────────────────────╮
│ --tpu               <str>   TPU accelerator variant. Supported: V5E1, V6E1.  │
│ --gpu               <str>   GPU accelerator variant. Supported: T4, L4, G4,  │
│                             H100, A100.                                      │
│                             If omitted (along with --tpu), a CPU runtime is  │
╰───────────────────────────────────────────────────────────────────────╯`;
const colab = {
  version: 'Version: 0.8.0\n', whoami: WHOAMI, help: HELP,
  usage: 'Current balance: 2535.25 compute units\nUsage rate: 1.76/hr\nActive assignments: 1\n',
  sessions: '[trainer] gpu-t4-s-abc123 | Hardware: T4 | Shape: STANDARD | Variant: GPU\n',
};

const valid = rows => {
  for (const { kind, key, properties } of rows) {
    assert.ok(Object.hasOwn(CATALOGUE, kind), `${kind} is not fed by the catalogue`);
    assert.equal(properties[model.object(kind).primaryKey], key, `${kind} ${key} carries its own key`);
    model.objectValidators.get(kind).parse(properties);
  }
};
const find = (rows, kind, key) => rows.find(row => row.kind === kind && row.key === key)?.properties;
const of = (rows, kind) => rows.filter(row => row.kind === kind);

test('an account is provider and account alone; a bare provider is not an identity', () => {
  const ok = validator(externalKey);
  ok.parse(`gcp:${BILLING}`);
  ok.parse(`gcp:${BILLING}:${PROJECT}:instances/1111111111111111111`);
  assert.throws(() => ok.parse('gcp'));
  assert.throws(() => ok.parse(`gcp:${BILLING}:a:b:c`));
  assert.throws(() => ok.parse(`colab:${ACTIVE}`), 'an email is never a key');
});

test('discovery runs only the commands on its list, as an argument list, with checked values', async () => {
  const calls = [];
  const exec = async (program, args) => { calls.push([program, ...args]); return { exitCode: 0, stdout: '{}', stderr: '' }; };
  const run = runner('gcloud', GCLOUD.read, { exec });
  const listed = await run(['compute', 'instances', 'list', `--project=${PROJECT}`, '--format=json']);
  assert.equal(listed.exitCode, 0);
  assert.match(listed.sha256, /^[a-f0-9]{64}$/);
  for (const args of [
    ['compute', 'instances', 'delete', 'lab', `--project=${PROJECT}`],
    ['compute', 'instances', 'list', `--project=${PROJECT};rm -rf ~`, '--format=json'],
    ['compute', 'instances', 'list', `--project=${PROJECT}`, '--format=json', '--impersonate-service-account=x'],
  ]) await assert.rejects(run(args), /not on the list/);
  assert.equal(calls.length, 1);
  const colabRun = runner('colab', COLAB.read, { exec });
  for (const args of [['new', '-s', 'x', '--gpu', 'T4'], ['--auth=adc', 'run', 'job.py'], ['--auth=adc', 'stop', '-s', 'x'], ['ssh']]) {
    await assert.rejects(colabRun(args), /not on the list/);
  }
  assert.ok(!allowListed(COLAB.read)(['--auth=adc', 'new']));
});

test('what Google Cloud reports becomes the catalogue rows, with no address, email or secret in them', () => {
  const rows = gcpRows({ at: AT, ...gcp });
  valid(rows);
  const scope = `gcp:${BILLING}:${PROJECT}`;
  assert.deepEqual(find(rows, 'CloudAccount', `gcp:${BILLING}`), {
    accountRef: `gcp:${BILLING}`, title: 'Example billing', providerRef: 'gcp', nativeAccountId: `billingAccounts/${BILLING}`,
    billingScopeRef: `billingAccounts/${BILLING}`, status: 'active', lastVerifiedAt: AT,
  });
  assert.equal(find(rows, 'CloudScope', scope).accountRef, `gcp:${BILLING}`);
  const lab = `${scope}:instances/1111111111111111111`;
  assert.deepEqual(find(rows, 'InfrastructureResource', lab), {
    resourceId: lab, title: 'lab', nativeResourceId: `projects/${PROJECT}/zones/asia-northeast1-b/instances/lab`, kind: 'gce_instance',
    providerRef: 'gcp', scopeRef: scope, regionRef: 'gcp:asia-northeast1-b', observedState: 'terminated', observedAt: AT, tags: ['role=research'],
  });
  assert.deepEqual(find(rows, 'ComputeInstance', lab), {
    instanceRef: lab, title: 'lab', nativeId: '1111111111111111111', poolRef: `${scope}:asia-northeast1/cpu`,
    hardware: 'e2-standard-8, SPOT', runtimeStatus: 'TERMINATED', health: 'unknown', lastObservedAt: AT,
  });
  // A GPU quota in a region counts for nothing while the project may hold no GPU anywhere.
  assert.equal(find(rows, 'ComputePool', `${scope}:asia-northeast1/nvidia-l4`).availability, 'unavailable');
  assert.equal(find(rows, 'ComputePool', `${scope}:asia-northeast1/nvidia-l4`).quota, 0);
  assert.equal(of(rows, 'ComputePool').filter(pool => pool.properties.gpuModel === 'nvidia-l4').length, 1, 'one pool per region and type');
  // Room in the quota is not stock: until an allocation shows it, availability is unknown.
  assert.equal(find(rows, 'ComputePool', `${scope}:asia-northeast1/cpu`).availability, 'unknown');
  assert.equal(find(rows, 'ComputePool', `${scope}:asia-northeast1/cpu`).capacity, 29);
  assert.equal(find(rows, 'ComputePool', `${scope}:asia-northeast1/ct5lp`).gpuModel, undefined);
  assert.equal(find(rows, 'ResourceQuota', `${scope}:global/GPUS_ALL_REGIONS`).limit, 0);
  assert.equal(find(rows, 'ResourceQuota', `${scope}:asia-northeast1/DISKS_TOTAL_GB`).unit, 'GB');
  assert.equal(find(rows, 'StorageResource', `${scope}:buckets/example-research`).regionRef, 'gcp:us-central1');
  assert.ok(find(rows, 'CloudRegion', 'gcp:us-central1'), 'a region named by a resource is in the catalogue');
  assert.equal(find(rows, 'CloudRegion', 'gcp:asia-northeast1-a').availabilityZone, 'asia-northeast1-a');
  assert.deepEqual(find(rows, 'CredentialBinding', `${scope}:gcloud`).permittedOperationSet, ['roles/owner'], 'only the roles of the active account');
  const text = JSON.stringify(rows);
  for (const held of ['@', '10.0.0.2', '203.0.113.7', 'ssh-ed25519']) assert.ok(!text.includes(held), `rows hold ${held}`);
});

test('a project that nobody pays for has no account to be keyed by, so Google Cloud discovery stops', () => {
  assert.throws(() => gcpRows({ at: AT, ...gcp, billing: { billingEnabled: false, projectId: PROJECT } }), /billing account/);
});

test('what the Colab CLI prints becomes the catalogue rows; the account is known by a digest of its email', () => {
  assert.deepEqual(parseUsage(colab.usage), { balance: 2535.25, ratePerHour: 1.76, assignments: 1 });
  assert.deepEqual(parseAccelerators(HELP), ['NONE', 'T4', 'L4', 'G4', 'H100', 'A100', 'V5E1', 'V6E1']);
  assert.deepEqual(parseSessions(colab.sessions), [{ name: 'trainer', endpoint: 'gpu-t4-s-abc123', hardware: 'T4', shape: 'STANDARD', variant: 'GPU' }]);
  assert.deepEqual(parseSessions('[colab] No active sessions found on server.\n'), []);
  assert.equal(parseWhoami(WHOAMI).email, ACTIVE);
  const rows = colabRows({ at: AT, ...colab });
  valid(rows);
  const account = of(rows, 'CloudAccount')[0].key;
  assert.match(account, /^colab:acct-[a-f0-9]{16}$/);
  const scope = `${account}:consumer`;
  assert.deepEqual(find(rows, 'ResourceQuota', `${scope}:compute-units`), {
    quotaId: `${scope}:compute-units`, title: 'Colab compute units', scopeRef: scope, resourceKind: 'colab_compute_units',
    limit: 2535.25, unit: 'compute_unit', observedAt: AT,
  });
  assert.equal(of(rows, 'ComputePool').length, 8);
  assert.ok(of(rows, 'ComputePool').every(pool => pool.properties.availability === 'unknown'), 'the CLI does not say which accelerators the tier allows');
  assert.equal(find(rows, 'ComputeInstance', `${scope}:gpu-t4-s-abc123`).poolRef, `${scope}:T4`);
  assert.deepEqual(find(rows, 'CredentialBinding', `${scope}:adc`).permittedOperationSet, ['cloud-platform', 'colaboratory', 'email', 'openid', 'userinfo.email']);
  assert.ok(!JSON.stringify(rows).includes('@'));
});

test('output that does not parse yields no fact; it never yields zero', () => {
  assert.equal(parseUsage('Current balance: unknown'), undefined);
  assert.throws(() => parseSessions('something new | that we cannot read'), /cannot read/);
  assert.throws(() => parseSessions(''), /empty output/);
  assert.throws(() => parseSessions('   \n\t  '), /empty output/);
  assert.throws(() => parseSessions(undefined), /empty output/);
  const rows = colabRows({ at: AT, ...colab, usage: 'Something else entirely' });
  assert.equal(of(rows, 'ResourceQuota').length, 0);
});

test('F-03 & F-06: GCP/Colab discovery redacts secrets in labels/names/stderr and validates SQL schema identifiers', async () => {
  // GCP redaction in billing displayName, project name, VM labels, and forbidden label keys.
  const dirtyGcp = gcpRows({
    at: AT,
    ...gcp,
    billingAccount: { ...gcp.billingAccount, displayName: 'Billing ops@corp.example sk-proj-1234567890abcdef' },
    project: { ...gcp.project, name: 'Lab 10.0.0.99 Bearer abcdefg==' },
    instances: [{
      ...gcp.instances[0],
      labels: { role: 'research', owner: 'ops@corp.example', api_key: 'sk-proj-secretkey1234', host: '192.168.1.42' },
    }],
  });
  const gcpSerialized = JSON.stringify(dirtyGcp);
  for (const leak of ['ops@corp.example', 'sk-proj-', '10.0.0.99', 'abcdefg==', 'api_key', '192.168.1.42']) {
    assert.ok(!gcpSerialized.includes(leak), `GCP rows must not leak ${leak}`);
  }

  // Colab redaction in session name & status.
  const dirtyColab = colabRows({
    at: AT,
    ...colab,
    sessions: '[user@corp.example] gpu-t4-s-abc123 | Hardware: T4 | Shape: STANDARD | Variant: GPU | Status: Bearer abcdefg==\n',
  });
  const colabSerialized = JSON.stringify(dirtyColab);
  assert.ok(!colabSerialized.includes('user@corp.example') && !colabSerialized.includes('abcdefg=='));

  // GCP surfaced stderr redaction on required command failure.
  const failingGcp = runner('gcloud', GCLOUD.read, {
    exec: async () => ({ exitCode: 1, stdout: '', stderr: 'ERROR: Bearer abcdefg== for ops@corp.example at 10.0.0.5' }),
  });
  await assert.rejects(
    () => discoverGcp({ run: failingGcp, project: PROJECT, at: AT }),
    err => !err.message.includes('abcdefg==') && !err.message.includes('ops@corp.example') && !err.message.includes('10.0.0.5'),
  );

  // SQL schema validation in catalogueQueryFor (F-06d).
  assert.match(catalogueQueryFor('CloudProvider'), /FROM "catalogue"\.resources/);
  for (const badSchema of ['catalogue; DROP TABLE x;--', 'catalogue" OR 1=1--', 'BAD_UPPER', '123', '']) {
    assert.throws(() => catalogueQueryFor('CloudProvider', badSchema), /Invalid SQL schema identifier/);
  }
});

test('every capability names its contract, and becomes available only when executor, CLI version and permissions validate', () => {
  const aliyunSample = aliyunRows({
    at: AT,
    version: '3.5.1',
    identity: { AccountId: '1234567890123456' },
    regions: ['ap-northeast-1'],
    instances: [{ InstanceId: 'i-bp1tokyo001', InstanceName: 'bybit-100usd-paper-tokyo', RegionId: 'ap-northeast-1', ZoneId: 'ap-northeast-1a', Status: 'Running', InstanceType: 'ecs.c6.large', Cpu: 2, Memory: 4096 }],
  });
  const rows = [...gcpRows({ at: AT, ...gcp }), ...colabRows({ at: AT, ...colab }), ...aliyunSample];
  const capabilities = of(rows, 'ResourceCapability').map(row => row.properties);
  assert.deepEqual(capabilities.map(c => c.semanticOperation).sort(), CAPABILITIES.map(c => c.operation).sort());
  for (const c of capabilities) {
    for (const field of ['inputSchema', 'outputSchema', 'idempotency', 'resultVerification', 'resourceSelector']) assert.ok(c[field], `${c.capabilityId} has ${field}`);
    // Discovery + the 7 P3 Colab sandbox-compute operations have wired executors and verified CLI version + scopes.
    assert.equal(c.availabilityState, 'available', `${c.capabilityId} is available when verified`);
  }
  // Missing required `colaboratory` scope keeps the 7 Colab compute ops unavailable while discovery remains gated.
  const withoutColabScope = colabRows({
    at: AT,
    ...colab,
    whoami: WHOAMI.replace('  - https://www.googleapis.com/auth/colaboratory\n', ''),
  });
  for (const op of ['AllocateCompute', 'PrepareResearchEnvironment', 'SubmitComputeJob', 'ReadComputeJobStatus', 'CollectArtifacts', 'CancelComputeJob', 'ReleaseCompute']) {
    assert.equal(find(withoutColabScope, 'ResourceCapability', `colab:${op}`).availabilityState, 'unavailable', `colab:${op} unavailable without colaboratory scope`);
  }
  const adapters = of(rows, 'ProviderAdapterBinding').map(row => row.properties);
  assert.deepEqual(adapters.map(a => a.adapterId).sort(), ['aliyun:aliyun-cli/3.5.1', 'colab:colab-cli/0.8.0', 'gcp:gcloud/550.0.0']);
  // Discovery reads: no command that allocates, runs, changes or deletes anything is on either discovery list.
  const changes = /^colab( --\S+)* (new|run|stop|exec|ssh|install|upload|rm|edit|auth|drivemount|restart-kernel|update|pay)\b|\b(create|delete|update|add|remove|set-iam-policy|start|stop|reset)\b/;
  assert.ok(adapters.every(a => a.executionMethod === 'cli' && a.allowedOperations.length && a.allowedOperations.every(op => !changes.test(op))));
});

test('a CLI of another version than the contracts were checked against leaves every capability unknown', () => {
  const rows = colabRows({ at: AT, ...colab, version: 'Version: 0.9.0\n' });
  assert.equal(find(rows, 'ResourceCapability', 'colab:DiscoverComputeCapabilities').availabilityState, 'unknown');
  assert.equal(find(rows, 'ResourceCapability', 'colab:DiscoverComputeCapabilities').providerAdapterRef, 'colab:colab-cli/0.9.0');
});

test('the Ontology reads every catalogue type from its own data source, keyed by the catalogue key', () => {
  for (const type of Object.keys(CATALOGUE)) {
    const source = document.dataSources.find(s => s.objectType === type);
    assert.ok(source, `${type} has a data source`);
    const { primaryKey, properties } = model.object(type);
    assert.deepEqual(Object.keys(source.properties).sort(), Object.keys(properties).sort());
    assert.equal(source.properties[primaryKey], 'key');
  }
});

test('the shipped relate step knows exactly the relations the catalogue keys hold', () => {
  const { handlers, sources } = register();
  assert.ok(handlers.has('RelateProviderResources'));
  assert.deepEqual([...sources.keys()].sort(), document.dataSources.map(s => s.apiName).sort());
  const expected = KEYS.filter(k => Object.hasOwn(CATALOGUE, k.type)).map(({ type, key, link, name, to, many }) => ({ type, key, link, name, to, many }));
  assert.deepEqual(RELATIONS, expected);
});

test('relating makes each relation what its key says, and only for the targets that exist', () => {
  const from = { type: 'CloudScope', id: 'gcp:A:p' };
  const changes = plan({ ref: from, properties: { accountRef: 'gcp:B' } }, { key: 'accountRef', many: false, link: 'CloudAccountContainsScopes', to: 'CloudAccount' },
    ['gcp:A'], new Set(['gcp:A', 'gcp:B']));
  assert.deepEqual(changes, {
    unlink: [{ type: 'CloudAccountContainsScopes', from, to: { type: 'CloudAccount', id: 'gcp:A' } }],
    link: [{ type: 'CloudAccountContainsScopes', from, to: { type: 'CloudAccount', id: 'gcp:B' } }],
  });
  const none = plan({ ref: from, properties: { accountRef: 'gcp:C' } }, { key: 'accountRef', many: false, link: 'L', to: 'CloudAccount' }, [], new Set(['gcp:A']));
  assert.deepEqual(none, { unlink: [], link: [] });
  // Multi-valued relation: deduplicates, skips missing targets, unlinks stale targets, and is idempotent.
  const pool = { type: 'ComputePool', id: 'colab:acct-1:consumer:T4' };
  const manyRel = { key: 'capabilityRefs', many: true, link: 'ComputePoolCapabilities', to: 'ResourceCapability' };
  const manyDiff = plan(
    { ref: pool, properties: { capabilityRefs: ['colab:AllocateCompute', 'colab:AllocateCompute', 'colab:Missing'] } },
    manyRel,
    ['colab:OldCap', 'colab:AllocateCompute'],
    new Set(['colab:AllocateCompute', 'colab:ReleaseCompute']),
  );
  assert.deepEqual(manyDiff, {
    unlink: [{ type: 'ComputePoolCapabilities', from: pool, to: { type: 'ResourceCapability', id: 'colab:OldCap' } }],
    link: [],
  });
  const idempotent = plan(
    { ref: from, properties: { accountRef: 'gcp:B' } },
    { key: 'accountRef', many: false, link: 'CloudAccountContainsScopes', to: 'CloudAccount' },
    ['gcp:B'],
    new Set(['gcp:A', 'gcp:B']),
  );
  assert.deepEqual(idempotent, { unlink: [], link: [] });
  // Stale link is removed even when the new key points at a target not yet in the graph.
  const staleCleared = plan(
    { ref: from, properties: { accountRef: 'gcp:Missing' } },
    { key: 'accountRef', many: false, link: 'CloudAccountContainsScopes', to: 'CloudAccount' },
    ['gcp:A'],
    new Set(['gcp:A']),
  );
  assert.deepEqual(staleCleared, {
    unlink: [{ type: 'CloudAccountContainsScopes', from, to: { type: 'CloudAccount', id: 'gcp:A' } }],
    link: [],
  });
});

test('RelateProviderResources links one provider idempotently, unlinks stale edges first, and ignores other providers', async () => {
  const { handlers, sources } = register();
  const relate = handlers.get('RelateProviderResources');
  await assert.rejects(() => handlers.get('ReadResourceCatalogue')(), /Data Connections/);
  await assert.rejects(() => sources.get('CloudAccountCatalogue').apply(), /Data Connections/);
  await assert.rejects(() => relate({ provider: { type: 'CloudAccount', id: 'gcp:x' } }, {}), /CloudProvider/);

  const rows = [...gcpRows({ at: AT, ...gcp }), ...colabRows({ at: AT, ...colab })];
  const store = new Map();
  for (const r of rows) {
    const bucket = store.get(r.kind) ?? [];
    bucket.push({ ref: { type: r.kind, id: r.key }, properties: r.properties });
    store.set(r.kind, bucket);
  }
  // Seed a stale single-cardinality edge to prove unlink runs before linkBatch.
  const scopeId = `gcp:${BILLING}:${PROJECT}`;
  const edges = [{ type: 'CloudAccountContainsScopes', from: { type: 'CloudScope', id: scopeId }, to: { type: 'CloudAccount', id: 'gcp:OLD' } }];
  const ops = [];
  const graph = {
    async read(ref) {
      const found = (store.get(ref.type) ?? []).find(o => o.ref.id === ref.id);
      if (!found) throw new Error(`Not found: ${ref.type}/${ref.id}`);
      return found;
    },
    async query({ type }) { return { items: store.get(type) ?? [] }; },
    async follow(ref, name) {
      const rel = RELATIONS.find(r => r.type === ref.type && r.name === name);
      return edges.filter(e => e.type === rel.link && e.from.type === ref.type && e.from.id === ref.id).map(e => ({ ref: e.to }));
    },
    async unlink(edge) {
      ops.push(['unlink', edge.type, edge.from.id, edge.to.id]);
      const idx = edges.findIndex(e => e.type === edge.type && e.from.type === edge.from.type && e.from.id === edge.from.id && e.to.type === edge.to.type && e.to.id === edge.to.id);
      if (idx >= 0) edges.splice(idx, 1);
    },
    async linkBatch(batch) {
      for (const edge of batch) {
        ops.push(['link', edge.type, edge.from.id, edge.to.id]);
        edges.push(edge);
      }
    },
  };
  const runRelate = async id => {
    let write;
    const provider = { type: 'CloudProvider', id };
    const returned = await relate({ provider }, { edit(res, fn) { write = fn; return res; } });
    assert.deepEqual(returned, provider);
    await write(graph);
  };

  await runRelate('gcp');
  assert.equal(ops[0][0], 'unlink', 'stale link is unlinked before new links are batched');
  assert.ok(edges.some(e => e.type === 'CloudAccountContainsScopes' && e.to.id === `gcp:${BILLING}`));
  assert.ok(!edges.some(e => e.to.id === 'gcp:OLD'));
  assert.ok(edges.every(e => e.from.id.startsWith('gcp:')), 'colab resources are not touched while relating gcp');

  // Re-running RelateProviderResources for gcp produces zero operations.
  ops.length = 0;
  await runRelate('gcp');
  assert.deepEqual(ops, [], 're-running RelateProviderResources is idempotent');
});

test('inventory reconciliation marks missing resources unknown ONLY on complete runs and is idempotent', () => {
  const initialRows = gcpRows({ at: AT, ...gcp });
  const existing = initialRows.map(r => ({ provider: 'gcp', kind: r.kind, key: r.key, properties: r.properties, missingSince: null }));
  const colabExisting = colabRows({ at: AT, ...colab }).map(r => ({ provider: 'colab', kind: r.kind, key: r.key, properties: r.properties, missingSince: null }));
  const allExisting = [...existing, ...colabExisting];

  // Partial run (complete: false) omits all compute instances -> existing rows MUST NOT flip to unknown.
  const partialRows = gcpRows({ at: '2026-12-04T07:00:00.000Z', ...gcp, instances: [], understood: false });
  const partial = reconcileDiscoveryRun(allExisting, { provider: 'gcp', at: '2026-12-04T07:00:00.000Z', rows: partialRows, complete: false });
  assert.deepEqual(partial.unknowns, []);
  assert.equal(find(partialRows, 'ResourceCapability', 'gcp:DiscoverCloudResources').availabilityState, 'unknown');
  assert.ok(!buildWriteRunSql({ provider: 'gcp', scope: 's', adapter: 'gcp:gcloud/550.0.0', at: AT, rows: partialRows, commands: [], complete: false }).includes('missing_since = COALESCE'));

  // Complete run (complete: true) with one VM removed -> removed VM transitions cleanly to unknown; colab untouched.
  const withoutCollector = gcpRows({ at: '2026-12-04T08:00:00.000Z', ...gcp, instances: [gcp.instances[0]] });
  const complete = reconcileDiscoveryRun(allExisting, { provider: 'gcp', at: '2026-12-04T08:00:00.000Z', rows: withoutCollector, complete: true });
  const collectorKey = `gcp:${BILLING}:${PROJECT}:instances/2222222222222222222`;
  const markedInfra = complete.unknowns.find(u => u.kind === 'InfrastructureResource' && u.key === collectorKey);
  const markedInst = complete.unknowns.find(u => u.kind === 'ComputeInstance' && u.key === collectorKey);
  assert.equal(markedInfra.properties.observedState, 'unknown');
  assert.equal(markedInst.properties.runtimeStatus, 'unknown');
  assert.equal(markedInst.properties.health, 'unknown');
  assert.equal(markedInst.missingSince, '2026-12-04T08:00:00.000Z');
  assert.ok(complete.unknowns.every(u => u.provider === 'gcp'), 'other providers are untouched');

  // Re-running the same complete run after applying unknowns produces zero further unknown transitions.
  const after = [...complete.upserts, ...complete.unknowns, ...colabExisting];
  const repeat = reconcileDiscoveryRun(after, { provider: 'gcp', at: '2026-12-04T09:00:00.000Z', rows: withoutCollector, complete: true });
  assert.deepEqual(repeat.unknowns, [], 'reconciling already-unknown resources is idempotent');

  // Reject invalid provider prefix or unknown kind before SQL generation.
  assert.throws(() => validateCatalogueRows([{ kind: 'CloudAccount', key: 'colab:acct-1', properties: { accountRef: 'colab:acct-1', title: 'x', providerRef: 'colab' } }], 'gcp'), /does not belong/);
  assert.throws(() => validateCatalogueRows([{ kind: 'Study', key: 'gcp:x', properties: {} }], 'gcp'), /not a catalogue type/);
});

test('discoverGcp, discoverColab and dry-run orchestrator handle fixture responses and unparseable output safely', async () => {
  const gcpResponses = {
    'version --format=json': { json: gcp.version },
    'auth list --filter=status:ACTIVE --format=json': { json: gcp.active },
    [`projects describe ${PROJECT} --format=json`]: { json: gcp.project },
    [`billing projects describe ${PROJECT} --format=json`]: { json: gcp.billing },
    [`billing accounts describe ${BILLING} --format=json`]: { json: gcp.billingAccount },
    [`projects get-iam-policy ${PROJECT} --format=json`]: { json: gcp.iam },
    [`compute instances list --project=${PROJECT} --format=json`]: { json: gcp.instances },
    [`storage buckets list --project=${PROJECT} --format=json`]: { json: gcp.buckets },
    [`compute project-info describe --project=${PROJECT} --format=json`]: { json: gcp.projectInfo },
    [`compute regions describe asia-northeast1 --project=${PROJECT} --format=json`]: { json: gcp.regions[0].describe },
    [`compute accelerator-types list --project=${PROJECT} --filter=zone:(asia-northeast1-a asia-northeast1-b) --format=json`]: { json: gcp.regions[0].accelerators },
  };
  const colabResponses = {
    version: { stdout: colab.version },
    'help new': { stdout: colab.help },
    '--config={config} --auth=adc whoami': { stdout: colab.whoami },
    '--config={config} --auth=adc sessions': { stdout: colab.sessions },
    '--config={config} --auth=adc usage': { stdout: colab.usage },
  };
  const summary = await discoverAndSync({
    providers: ['gcp', 'colab'],
    dryRun: true,
    fixture: { at: AT, gcp: { projects: [PROJECT], regions: ['asia-northeast1'], responses: gcpResponses }, colab: { responses: colabResponses } },
  });
  assert.equal(summary.mode, 'dry-run');
  assert.deepEqual(summary.runs.map(r => [r.provider, r.complete]), [['gcp', true], ['colab', true]]);
  assert.ok(!JSON.stringify(summary).includes(ACTIVE), 'dry-run summary holds no email');

  // Unparseable or empty sessions output marks complete: false even when exitCode is 0 (F-06c).
  const brokenColab = await discoverColab({
    run: runner('colab', COLAB.read, { exec: fixtureExec({ ...colabResponses, '--config={config} --auth=adc sessions': { stdout: 'unrecognized line' } }) }),
    config: '/tmp/test-colab.json',
    at: AT,
  });
  assert.equal(brokenColab.complete, false);
  assert.equal(find(brokenColab.rows, 'ResourceCapability', 'colab:DiscoverComputeCapabilities').availabilityState, 'unknown');

  const emptySessionsColab = await discoverColab({
    run: runner('colab', COLAB.read, { exec: fixtureExec({ ...colabResponses, '--config={config} --auth=adc sessions': { stdout: '   \n' } }) }),
    config: '/tmp/test-colab.json',
    at: AT,
  });
  assert.equal(emptySessionsColab.complete, false, 'empty colab sessions stdout must never mark discovery complete');
  assert.equal(find(emptySessionsColab.rows, 'ResourceCapability', 'colab:DiscoverComputeCapabilities').availabilityState, 'unknown');

  const brokenGcp = await discoverGcp({
    run: runner('gcloud', GCLOUD.read, { exec: fixtureExec({ ...gcpResponses, [`compute instances list --project=${PROJECT} --format=json`]: { stdout: '{not-json' } }) }),
    project: PROJECT,
    regions: ['asia-northeast1'],
    at: AT,
  });
  assert.equal(brokenGcp.complete, false);
  assert.equal(find(brokenGcp.rows, 'ResourceCapability', 'gcp:DiscoverCloudResources').availabilityState, 'unknown');
});

test('V2 build emits hashed implementation.mjs and loads cleanly in the pinned Foundry engine', async () => {
  const built = artifactsV2();
  const source = readFileSync(new URL('../implementation.mjs', import.meta.url));
  assert.ok(built['implementation.mjs'].equals(source));
  const manifest = JSON.parse(built['manifest.json'].toString('utf8'));
  assert.equal(manifest.implementation.file, 'implementation.mjs');
  assert.equal(manifest.implementation.sha256, createHash('sha256').update(source).digest('hex'));
  const installed = await loadInstallation(fileURLToPath(new URL('../package/manifest.json', import.meta.url)));
  assert.equal(installed.model.document.id, 'MondayV2');
  assert.equal(installed.model.sources.size, Object.keys(CATALOGUE).length + Object.keys(DOMAIN_SOURCES).length);
});

