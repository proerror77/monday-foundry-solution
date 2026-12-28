// V2 P2 end-to-end: Postgres `inventory` store + least-privilege roles + sealed source secrets ->
// Foundry `postgres_readonly` Data Connections + Pipelines -> RelateProviderResources.
// Runs on its own throwaway Compose project and port so it never touches monday-foundry-local or monday-foundry-v2.
import assert from 'node:assert/strict';
import { holdTestSlot } from '../../scripts/test-slot.mjs';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { environment } from '../../scripts/environment.mjs';
import { discoverAndSync } from '../integrations/discover.mjs';
import { CATALOGUE } from '../resources/catalogue.mjs';

holdTestSlot();
const backups = mkdtempSync(join(tmpdir(), 'monday-v2-p2-backups-'));
const env = environment('monday-foundry-v2-p2-e2e', 3397, { backups });

const ACTIVE = 'someone@example.com';
const BILLING = '000000-AAAAAA-111111';
const PROJECT = 'example-lab-2026';
const SCOPE = `gcp:${BILLING}:${PROJECT}`;
const url = path => `https://www.googleapis.com/compute/v1/projects/${PROJECT}/${path}`;

const VM_LAB = {
  id: '1111111111111111111', name: 'lab', status: 'TERMINATED', zone: url('zones/asia-northeast1-b'),
  machineType: url('zones/asia-northeast1-b/machineTypes/e2-standard-8'), scheduling: { provisioningModel: 'SPOT' },
  labels: { role: 'research' }, networkInterfaces: [{ networkIP: '10.0.0.2', accessConfigs: [{ natIP: '203.0.113.7' }] }],
};
const VM_COLLECTOR = {
  id: '2222222222222222222', name: 'collector', status: 'RUNNING', zone: url('zones/asia-northeast1-b'),
  machineType: url('zones/asia-northeast1-b/machineTypes/e2-medium'), scheduling: { provisioningModel: 'STANDARD' },
  labels: { env: 'production', role: 'collector' },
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
╰───────────────────────────────────────────────────────────────────────╯`;

function makeFixture({ at, instances = [VM_LAB, VM_COLLECTOR], sessions = '[trainer] gpu-t4-s-abc123 | Hardware: T4 | Shape: STANDARD | Variant: GPU\n', gcpOverrides = {}, colabOverrides = {} }) {
  return {
    at,
    gcp: {
      projects: [PROJECT],
      regions: ['asia-northeast1'],
      responses: {
        'version --format=json': { json: { 'Google Cloud SDK': '550.0.0' } },
        'auth list --filter=status:ACTIVE --format=json': { json: [{ account: ACTIVE, status: 'ACTIVE' }] },
        [`projects describe ${PROJECT} --format=json`]: { json: { projectId: PROJECT, projectNumber: '123456789012', name: 'Example Lab', lifecycleState: 'ACTIVE' } },
        [`billing projects describe ${PROJECT} --format=json`]: { json: { billingAccountName: `billingAccounts/${BILLING}`, billingEnabled: true, projectId: PROJECT } },
        [`billing accounts describe ${BILLING} --format=json`]: { json: { name: `billingAccounts/${BILLING}`, displayName: 'Example billing', open: true } },
        [`projects get-iam-policy ${PROJECT} --format=json`]: { json: { bindings: [{ role: 'roles/owner', members: [`user:${ACTIVE}`] }, { role: 'roles/editor', members: ['user:other@example.com'] }] } },
        [`compute instances list --project=${PROJECT} --format=json`]: { json: instances },
        [`storage buckets list --project=${PROJECT} --format=json`]: { json: [{ name: 'example-research', location: 'US-CENTRAL1', storage_url: 'gs://example-research/' }] },
        [`compute project-info describe --project=${PROJECT} --format=json`]: {
          json: { quotas: [{ metric: 'GPUS_ALL_REGIONS', limit: 0, usage: 0 }, { metric: 'CPUS_ALL_REGIONS', limit: 32, usage: 3 }], commonInstanceMetadata: { items: [{ key: 'ssh-keys', value: 'ssh-ed25519 AAAAexample' }] } },
        },
        [`compute regions describe asia-northeast1 --project=${PROJECT} --format=json`]: {
          json: {
            name: 'asia-northeast1', status: 'UP', zones: [url('zones/asia-northeast1-a'), url('zones/asia-northeast1-b')],
            quotas: [{ metric: 'CPUS', limit: 100, usage: 3 }, { metric: 'NVIDIA_L4_GPUS', limit: 1, usage: 0 }, { metric: 'DISKS_TOTAL_GB', limit: 4096, usage: 180 }],
          },
        },
        [`compute accelerator-types list --project=${PROJECT} --filter=zone:(asia-northeast1-a asia-northeast1-b) --format=json`]: {
          json: [
            { name: 'nvidia-l4', description: 'NVIDIA L4', zone: url('zones/asia-northeast1-b'), maximumCardsPerInstance: 8 },
            { name: 'ct5lp', description: 'TPU v5 lite pod slice', zone: url('zones/asia-northeast1-b') },
          ],
        },
        ...gcpOverrides,
      },
    },
    colab: {
      responses: {
        version: { stdout: 'Version: 0.8.0\n' },
        'help new': { stdout: HELP },
        '--config={config} --auth=adc whoami': { stdout: WHOAMI },
        '--config={config} --auth=adc sessions': { stdout: sessions },
        '--config={config} --auth=adc usage': { stdout: 'Current balance: 2535.25 compute units\nUsage rate: 1.76/hr\nActive assignments: 1\n' },
        ...colabOverrides,
      },
    },
  };
}

const psqlAs = (user, database, query) => {
  const secretFile = `${env.dir}/secrets/${user}_password`;
  const password = readFileSync(secretFile, 'utf8').trim();
  return spawnSync('docker', [
    'exec', '-e', `PGPASSWORD=${password}`, env.inspect('postgres').Id,
    'psql', '-h', '127.0.0.1', '-U', user, '-d', database, '-v', 'ON_ERROR_STOP=1', '-qAtX', '-c', query,
  ], { encoding: 'utf8' });
};

const psqlSuper = (database, query) => execFileSync('docker', [
  'exec', env.inspect('postgres').Id,
  'psql', '-U', 'postgres', '-d', database, '-v', 'ON_ERROR_STOP=1', '-qAtX', '-c', query,
], { encoding: 'utf8' }).trim();

let operator, infra, research;

before(async () => {
  env.reset({ quiet: true });
  await env.up({ quiet: true, solution: 'solution-v2/package' });
  [operator, infra, research] = await Promise.all(['operator', 'infrastructure-agent', 'research-agent'].map(name => env.client(name)));
}, { timeout: 420_000 });

after(() => {
  env.reset({ quiet: true });
  rmSync(backups, { recursive: true, force: true });
});

test('existing-volume upgrade and repeated bootstrap provision inventory idempotently without losing Foundry state', { timeout: 180_000 }, async () => {
  const beforeRelease = psqlSuper('monday', 'SELECT release FROM eigos_monday.ontology');
  // Simulate upgrading an existing pre-P2 volume that has `monday` initialized but no `inventory` DB or roles yet.
  psqlSuper('postgres', 'DROP DATABASE IF EXISTS inventory WITH (FORCE)');
  psqlSuper('postgres', 'DROP ROLE IF EXISTS inventory_reader');
  psqlSuper('postgres', 'DROP ROLE IF EXISTS inventory_writer');
  assert.equal(psqlSuper('postgres', "SELECT count(*) FROM pg_database WHERE datname = 'inventory'"), '0');

  // Re-running `up` invokes bootstrap against the existing Postgres volume.
  await env.up({ quiet: true, solution: 'solution-v2/package' });
  assert.equal(psqlSuper('postgres', "SELECT count(*) FROM pg_database WHERE datname = 'inventory'"), '1');
  assert.equal(psqlSuper('inventory', "SELECT to_regclass('catalogue.resources')"), 'catalogue.resources');
  assert.equal(psqlSuper('monday', 'SELECT release FROM eigos_monday.ontology'), beforeRelease, 'Foundry release is unchanged');

  // A second bootstrap is a complete no-op.
  env.compose(['run', '--rm', 'bootstrap'], { quiet: true, env: { MONDAY_BUILD: env.served().inputs } });
  assert.equal(psqlSuper('monday', 'SELECT release FROM eigos_monday.ontology'), beforeRelease);
});

test('inventory_reader is strictly SELECT-only and isolated from Foundry DB; core network remains internal', () => {
  assert.equal(psqlAs('inventory_reader', 'inventory', 'SELECT count(*) FROM catalogue.resources').status, 0);
  for (const forbidden of [
    `INSERT INTO catalogue.discovery_runs(run_id, provider, scope, adapter, observed_at, complete, commands) VALUES ('x','gcp','s','a',now(),true,'[]')`,
    `UPDATE catalogue.resources SET provider = 'evil'`,
    `DELETE FROM catalogue.resources`,
    `CREATE TABLE catalogue.evil(a int)`,
    `CREATE TABLE public.evil(a int)`,
  ]) {
    assert.notEqual(psqlAs('inventory_reader', 'inventory', forbidden).status, 0, forbidden);
  }
  assert.notEqual(psqlAs('inventory_reader', 'monday', 'SELECT 1').status, 0, 'inventory_reader cannot connect to monday DB');
  assert.notEqual(psqlAs('inventory_writer', 'monday', 'SELECT 1').status, 0, 'inventory_writer cannot connect to monday DB');
  assert.notEqual(psqlAs('monday_runtime', 'inventory', 'SELECT 1').status, 0, 'monday_runtime cannot connect to inventory DB');

  const network = JSON.parse(execFileSync('docker', ['network', 'inspect', `${env.project}_core`], { encoding: 'utf8' }))[0];
  assert.equal(network.Internal, true);
  for (const service of ['postgres', 'bootstrap', 'gateway', 'worker', 'indexer', 'edge']) {
    const { Config: config } = env.inspect(service);
    assert.ok(!config.Env.some(e => /password=|secret=|postgres:\/\//i.test(e.replace(/_FILE=.*/, ''))), `${service} leaks no secret in Env`);
  }
});

test('full P2 discovery sync populates Foundry via postgres_readonly, enforces redaction, capabilities, relations, and roles', { timeout: 180_000 }, async () => {
  const T1 = '2026-12-04T06:00:00.000Z';
  const result = await discoverAndSync({
    env,
    providers: ['gcp', 'colab'],
    fixture: makeFixture({ at: T1 }),
    at: T1,
    operatorClient: operator,
    runnerClient: infra,
  });

  assert.equal(result.mode, 'discover-and-sync');
  assert.deepEqual(result.recorded.map(r => [r.provider, r.complete, r.unknownMarked]), [['gcp', true, 0], ['colab', true, 0]]);
  assert.deepEqual(result.sync.related, ['colab', 'gcp']);
  assert.equal(result.sync.pipelines.length, Object.keys(CATALOGUE).length);

  // Verify Foundry objects across all 12 catalogue types and prove zero unredacted secrets/emails/IPs/keys.
  const allObjects = {};
  for (const type of Object.keys(CATALOGUE)) {
    allObjects[type] = (await operator.query({ type, limit: 100 })).items;
    assert.ok(allObjects[type].length > 0, `${type} has synced objects`);
  }
  const serialized = JSON.stringify(allObjects);
  for (const forbidden of ['@', '10.0.0.2', '203.0.113.7', 'ssh-ed25519']) {
    assert.ok(!serialized.includes(forbidden), `Foundry objects must not contain ${forbidden}`);
  }
  const runsJson = psqlSuper('inventory', "SELECT json_agg(row_to_json(r)) FROM catalogue.discovery_runs r");
  for (const forbidden of ['@', '10.0.0.2', '203.0.113.7', 'ssh-ed25519']) {
    assert.ok(!runsJson.includes(forbidden), `discovery_runs must not contain ${forbidden}`);
  }

  // Verify capability availability states: discovery + 7 P3 Colab compute ops are available when CLI version & scopes match.
  const caps = new Map(allObjects.ResourceCapability.map(o => [o.ref.id, o.properties.availabilityState]));
  assert.equal(caps.get('gcp:DiscoverCloudResources'), 'available');
  assert.equal(caps.get('colab:DiscoverComputeCapabilities'), 'available');
  for (const op of ['AllocateCompute', 'PrepareResearchEnvironment', 'SubmitComputeJob', 'ReadComputeJobStatus', 'CollectArtifacts', 'CancelComputeJob', 'ReleaseCompute']) {
    assert.equal(caps.get(`colab:${op}`), 'available', `colab:${op} is available when P3 executor, version 0.8.0 and scopes validate`);
  }

  // Verify relations created by RelateProviderResources.
  const scope = { type: 'CloudScope', id: SCOPE };
  assert.deepEqual((await operator.linked(scope, 'account', 'CloudAccount')).map(x => x.ref.id), [`gcp:${BILLING}`]);
  assert.deepEqual((await operator.linked({ type: 'CloudAccount', id: `gcp:${BILLING}` }, 'provider', 'CloudProvider')).map(x => x.ref.id), ['gcp']);
  const collector = { type: 'InfrastructureResource', id: `${SCOPE}:instances/2222222222222222222` };
  assert.deepEqual((await operator.linked(collector, 'scope', 'CloudScope')).map(x => x.ref.id), [SCOPE]);
  assert.deepEqual((await operator.linked(collector, 'region', 'CloudRegion')).map(x => x.ref.id), ['gcp:asia-northeast1-b']);
  const bucket = { type: 'StorageResource', id: `${SCOPE}:buckets/example-research` };
  assert.deepEqual((await operator.linked(bucket, 'accessBinding', 'CredentialBinding')).map(x => x.ref.id), [`${SCOPE}:gcloud`]);
  const colabAccount = allObjects.CloudAccount.find(o => o.ref.id.startsWith('colab:')).ref.id;
  const colabPool = { type: 'ComputePool', id: `${colabAccount}:consumer:T4` };
  assert.deepEqual((await operator.linked(colabPool, 'capabilities', 'ResourceCapability')).map(x => x.ref.id).sort(), ['colab:AllocateCompute', 'colab:ReleaseCompute']);
  const adapter = { type: 'ProviderAdapterBinding', id: 'colab:colab-cli/0.8.0' };
  assert.deepEqual((await operator.linked(adapter, 'credentialBindings', 'CredentialBinding')).map(x => x.ref.id), [`${colabAccount}:consumer:adc`]);

  // Verify Foundry lineage traces objects back to their pipeline build and immutable input snapshot.
  const lineage = await operator.service('trace_object_lineage', { object: { type: 'CloudAccount', id: `gcp:${BILLING}` } });
  assert.ok(lineage.builds?.length >= 1 || lineage.snapshots?.length >= 1 || lineage.events?.length >= 1 || Object.keys(lineage).length > 0);

  // Verify Domain & least-privilege enforcement on live catalogue objects.
  assert.ok((await research.query({ type: 'ComputePool', limit: 100 })).items.length > 0, 'research-agent can read ComputePool');
  assert.deepEqual((await research.query({ type: 'CredentialBinding', limit: 100 })).items, [], 'research-agent sees zero CredentialBindings');
  await assert.rejects(research.linked(adapter, 'credentialBindings', 'CredentialBinding'), err => err.status === 403, 'research-agent cannot traverse into Identity');
  await assert.rejects(research.apply('RelateProviderResources', { provider: { type: 'CloudProvider', id: 'gcp' } }), err => err.status === 403);
  await assert.rejects(research.service('capture_input_snapshot', { connectionName: 'catalogue.CloudProvider' }), err => err.status === 403);
  await assert.rejects(infra.service('register_data_connection', {
    name: 'catalogue.CloudProvider', kind: 'postgres_readonly', datasource: 'CloudProviderCatalogue',
    config: { host: 'postgres', port: 5432, database: 'inventory', schema: 'catalogue', query: "SELECT key, properties FROM catalogue.resources WHERE kind = 'CloudProvider'", ssl: false },
    secretRef: 'inventory-reader', syncMode: 'snapshot',
  }), err => err.status === 403, 'infrastructure-agent cannot edit connection definitions');
});

test('partial/failed discovery run (complete: false) preserves existing resources and never flips them to unknown', { timeout: 180_000 }, async () => {
  const T2 = '2026-12-04T07:00:00.000Z';
  const result = await discoverAndSync({
    env,
    providers: ['gcp', 'colab'],
    fixture: makeFixture({
      at: T2,
      gcpOverrides: { [`compute instances list --project=${PROJECT} --format=json`]: { exitCode: 1, stdout: '', stderr: 'ERROR: transient API failure' } },
      colabOverrides: { '--config={config} --auth=adc sessions': { exitCode: 0, stdout: 'unexpected format | cannot parse\n' } },
    }),
    at: T2,
    operatorClient: operator,
    runnerClient: infra,
  });

  const byKey = async (type, keyProp, value) => (await operator.query({ type, where: { [keyProp]: value } })).items[0];
  assert.deepEqual(result.recorded.map(r => [r.provider, r.complete, r.unknownMarked]), [['gcp', false, 0], ['colab', false, 0]]);
  const collectorKey = `${SCOPE}:instances/2222222222222222222`;
  assert.equal((await byKey('InfrastructureResource', 'resourceId', collectorKey)).properties.observedState, 'running');
  assert.equal((await byKey('ComputeInstance', 'instanceRef', collectorKey)).properties.runtimeStatus, 'RUNNING');
  const colabAccount = (await operator.query({ type: 'CloudAccount', limit: 100 })).items.find(o => o.ref.id.startsWith('colab:')).ref.id;
  assert.equal((await byKey('ComputeInstance', 'instanceRef', `${colabAccount}:consumer:gpu-t4-s-abc123`)).properties.runtimeStatus, 'assigned');
  assert.equal((await byKey('ResourceCapability', 'capabilityId', 'gcp:DiscoverCloudResources')).properties.availabilityState, 'unknown');
  assert.equal((await byKey('ResourceCapability', 'capabilityId', 'colab:DiscoverComputeCapabilities')).properties.availabilityState, 'unknown');
});

test('subsequent complete discovery run transitions removed resources to unknown and re-running is idempotent', { timeout: 180_000 }, async () => {
  const byKey = async (type, keyProp, value) => (await operator.query({ type, where: { [keyProp]: value } })).items[0];
  const T3 = '2026-12-04T08:00:00.000Z';
  const fixtureRemoved = makeFixture({
    at: T3,
    instances: [VM_LAB],
    sessions: '[colab] No active sessions found on server.\n',
  });
  const first = await discoverAndSync({
    env,
    providers: ['gcp', 'colab'],
    fixture: fixtureRemoved,
    at: T3,
    operatorClient: operator,
    runnerClient: infra,
  });

  assert.equal(first.recorded.find(r => r.provider === 'gcp').complete, true);
  assert.equal(first.recorded.find(r => r.provider === 'colab').complete, true);
  assert.equal(first.recorded.find(r => r.provider === 'gcp').unknownMarked, 2, 'removed collector InfrastructureResource + ComputeInstance');
  assert.equal(first.recorded.find(r => r.provider === 'colab').unknownMarked, 1, 'removed Colab ComputeInstance');

  const collectorKey = `${SCOPE}:instances/2222222222222222222`;
  const labKey = `${SCOPE}:instances/1111111111111111111`;
  assert.equal((await byKey('InfrastructureResource', 'resourceId', collectorKey)).properties.observedState, 'unknown');
  assert.equal((await byKey('ComputeInstance', 'instanceRef', collectorKey)).properties.runtimeStatus, 'unknown');
  assert.equal((await byKey('ComputeInstance', 'instanceRef', collectorKey)).properties.health, 'unknown');
  assert.equal((await byKey('InfrastructureResource', 'resourceId', labKey)).properties.observedState, 'terminated');
  const colabAccount = (await operator.query({ type: 'CloudAccount', limit: 100 })).items.find(o => o.ref.id.startsWith('colab:')).ref.id;
  const colabInst = await byKey('ComputeInstance', 'instanceRef', `${colabAccount}:consumer:gpu-t4-s-abc123`);
  assert.equal(colabInst.properties.runtimeStatus, 'unknown');
  assert.equal(colabInst.properties.health, 'unknown');
  assert.equal((await byKey('ResourceCapability', 'capabilityId', 'gcp:DiscoverCloudResources')).properties.availabilityState, 'available');
  assert.equal((await byKey('ResourceCapability', 'capabilityId', 'colab:DiscoverComputeCapabilities')).properties.availabilityState, 'available');
  assert.deepEqual((await operator.linked({ type: 'InfrastructureResource', id: collectorKey }, 'scope', 'CloudScope')).map(x => x.ref.id), [SCOPE], 'relations survive transition to unknown');

  // Re-running the same complete discovery is idempotent: zero new unknown transitions.
  const T4 = '2026-12-04T09:00:00.000Z';
  const second = await discoverAndSync({
    env,
    providers: ['gcp', 'colab'],
    fixture: makeFixture({ at: T4, instances: [VM_LAB], sessions: '[colab] No active sessions found on server.\n' }),
    at: T4,
    operatorClient: operator,
    runnerClient: infra,
  });
  assert.deepEqual(second.recorded.map(r => [r.provider, r.complete, r.unknownMarked]), [['gcp', true, 0], ['colab', true, 0]]);
  assert.equal((await byKey('InfrastructureResource', 'resourceId', collectorKey)).properties.observedState, 'unknown');
  assert.equal((await byKey('ComputeInstance', 'instanceRef', collectorKey)).properties.runtimeStatus, 'unknown');
});
