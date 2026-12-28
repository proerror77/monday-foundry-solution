// V2 starts by itself, in its own throwaway Compose project, and each Agent may see its own Domains only.
import assert from 'node:assert/strict';
import { holdTestSlot } from '../../scripts/test-slot.mjs';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { environment, ISSUER, TENANT } from '../../scripts/environment.mjs';
import { DOMAINS } from '../ontology/index.mjs';

const policies = JSON.parse(readFileSync(new URL('../policies/roles.json', import.meta.url), 'utf8'));

holdTestSlot();
const backups = mkdtempSync(join(tmpdir(), 'monday-v2-backups-'));
const env = environment('monday-foundry-v2-e2e', 3398, { backups });
const roles = { operator: null };
before(async () => {
  env.reset({ quiet: true });
  await env.up({ quiet: true, solution: 'solution-v2/package' });
  for (const name of Object.keys(roles)) roles[name] = await env.client(name);
}, { timeout: 420_000 });
after(() => { env.reset({ quiet: true }); rmSync(backups, { recursive: true, force: true }); });

const sees = async (client, type) => client.query({ type }).then(r => r.items.length, error => { assert.equal(error.status, 403, error.message); return 'refused'; });

test('V2 publishes as its own release and holds nothing', async () => {
  for (const { types } of DOMAINS) for (const { apiName } of types) assert.equal(await sees(roles.operator, apiName), 0, apiName);
});

test('each Agent may view the objects of the Domains it names, and of no other', () => {
  const { Id } = env.inspect('postgres');
  const viewable = name => execFileSync('docker', ['exec', Id, 'psql', '-qAtX', '-U', 'postgres', '-d', 'monday', '-c',
    `SELECT resource FROM eigos_monday.resource_grants WHERE subject='${digest([ISSUER, TENANT, name])}' AND permission='view_objects' ORDER BY 1`], { encoding: 'utf8' })
    .trim().split('\n').filter(Boolean).map(resource => resource.split('/').at(-1));
  const home = new Map(DOMAINS.flatMap(d => d.types.map(t => [t.apiName, d.apiName])));
  for (const [name, { reads }] of Object.entries(policies.principals)) {
    const seen = viewable(name).filter(type => home.has(type)).map(type => home.get(type));
    assert.deepEqual([...new Set(seen)].sort(), [...reads].sort(), name);
    assert.equal(viewable(name).filter(type => home.has(type)).length, DOMAINS.filter(d => reads.includes(d.apiName)).reduce((n, d) => n + d.types.length, 0), `${name} sees every type of its Domains`);
  }
});

test('a backup of V2 restores as V2', async () => {
  const { file } = await env.backup();
  await env.restore(file, { quiet: true });
  roles.operator = await env.client('operator');
  assert.equal(await sees(roles.operator, 'Study'), 0, 'MondayV2 is served again');
  assert.equal(env.served().solution, 'solution-v2/package');
});
