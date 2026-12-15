import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { document } from '../ontology/index.mjs';
import { domainQueryFor } from '../integrations/domain-sync.mjs';
import { digest, policyDigest } from '../integrations/paper-model.mjs';
import { PAPER_TYPES } from '../integrations/paper-projection.mjs';
import { syncPaper } from '../integrations/sync-paper.mjs';

function setup(t) {
  const dir = mkdtempSync(join(tmpdir(), 'sync-paper-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const journal = new DatabaseSync(join(dir, 'paper.sqlite'));
  journal.exec('CREATE TABLE run(id TEXT, policy TEXT); CREATE TABLE samples(sequence INTEGER, payload TEXT, hash TEXT)');
  const runId = 'test-session';
  journal.prepare('INSERT INTO run VALUES (?, ?)').run(runId, policyDigest);
  let hash = digest([runId, policyDigest]);
  for (let i = 1; i <= 3; i++) {
    const at = Date.parse('2026-01-01T00:00:00Z') + i * 15000;
    const bid = [['1000', '2']], ask = [['1000.1', '3']];
    const binance = { T: at, bids: bid, asks: ask };
    const bybit = { retCode: 0, result: { s: 'ETHUSDT', cts: at, b: bid, a: ask } };
    const scan = { at, started: at - 500,
      replies: [binance, bybit, bybit].map(body => ({ received: at, body: JSON.stringify(body) })) };
    hash = digest([hash, i, scan]);
    journal.prepare('INSERT INTO samples VALUES (?, ?, ?)').run(i, JSON.stringify(scan), hash);
  }
  journal.close();
  writeFileSync(join(dir, 'status.json'), '{"accepted":true}');
  const inventoryTarget = { host: 'postgres', port: 5432, database: 'inventory' };
  const inventory = [], actions = [], registrations = [], graph = new Map();
  const anchor = { name: 'domain.ExecutionVenue', kind: 'postgres_readonly', datasource: 'ExecutionVenueSource',
    secretRef: 'inventory-reader', syncMode: 'snapshot',
    config: { ...inventoryTarget, query: domainQueryFor('ExecutionVenue') } };
  const connections = [anchor];
  const client = {
    organization: 'monday', ontology: 'MondayV2',
    async query({ where }) {
      const item = graph.get(Object.values(where)[0]);
      return { items: item ? [item] : [] };
    },
    async linked(ref, link) {
      return [graph.get(graph.get(ref.id).properties[link + 'Ref'])];
    },
    async service(method, input) {
      switch (method) {
        case 'raw_definition': return document;
        case 'validate_action': return { valid: true };
        case 'list_data_connections': return { items: connections };
        case 'list_pipelines': return { items: [] };
        case 'register_data_connection': registrations.push(input.name); connections.push(input); return input;
        case 'register_pipeline': return { ...input, id: input.name };
        case 'capture_input_snapshot': return { id: input.connectionName + '-snapshot' };
        case 'run_pipeline': {
          const kind = input.pipelineId.slice(7);
          const rows = inventory.filter(r => r.kind === kind);
          for (const row of rows) graph.set(row.key,
            { ref: { type: kind, id: row.key }, properties: structuredClone(row.properties) });
          return { state: 'succeeded', quarantinedRows: 0, emittedRows: rows.length, id: input.pipelineId + '-build' };
        }
        case 'trace_object_lineage': {
          const name = 'domain.' + input.object.type;
          return { records: [{ pipelineName: name, outcome: 'emitted', inputSnapshotId: name + '-snapshot', buildId: name + '-build' }] };
        }
        default: assert.fail(method);
      }
    },
    async apply(action, input) { actions.push([action, input]); },
  };
  async function execSql(sql) {
    if (sql.startsWith('SELECT')) return JSON.stringify(inventory);
    const encoded = sql.match(/decode\('([a-zA-Z0-9+/=]+)'/)[1];
    const run = JSON.parse(Buffer.from(encoded, 'base64'));
    assert.equal(run.complete, false);
    for (const row of run.rows) inventory.push({ ...row, domain: run.domain, source_name: run.sourceName });
    return JSON.stringify({ rowCount: run.rows.length });
  }
  return { opts: { dir, client, inventoryTarget, execSql, apply: true }, inventory, actions, registrations, graph };
}

test('only verified paper data enters ten pipelines, then all 24 parent links and exact builds are checked', async t => {
  const { opts, actions, registrations, inventory } = setup(t);
  const plan = await syncPaper({ dir: opts.dir });
  assert.equal(plan.session.accepted, false);
  assert.equal(plan.session.phase, 'observing');
  const result = await syncPaper(opts);
  assert.equal(result.found, 25);
  assert.equal(result.links, 24);
  assert.deepEqual(registrations, PAPER_TYPES.map(t => 'domain.' + t));
  assert.equal((await syncPaper(opts)).mode, 'reused');
  assert.equal(inventory.length, 25);
  assert.deepEqual(actions, [['RelateDomainRecords', { domain: 'Trading' }]]);
});

test('paper pins registrations to the selected Trading reader and rejects an existing mismatch before writing', async t => {
  const { opts, inventory, actions, registrations } = setup(t);
  const { items } = await opts.client.service('list_data_connections');
  await assert.rejects(syncPaper({ ...opts, readerProfile: '' }), /MONDAY_READER_PROFILE/);
  opts.readerProfile = 'monday-split';
  await assert.rejects(syncPaper(opts), /inventory connection for ExecutionVenue/);
  items[0].secretRef = 'monday-inventory-reader';
  const type = PAPER_TYPES[0];
  items.push({ ...items[0], name: 'domain.' + type, datasource: type + 'Source', secretRef: 'inventory-reader',
    config: { ...opts.inventoryTarget, query: domainQueryFor(type) } });
  await assert.rejects(syncPaper(opts), new RegExp('inventory connection for ' + type));
  assert.deepEqual([inventory, actions, registrations], [[], [], []]);
  items.pop();
  assert.equal((await syncPaper(opts)).mode, 'applied');
  assert.equal(registrations.length, 10);
  assert.ok(items.every(c => c.secretRef === 'monday-inventory-reader'));
  assert.equal((await syncPaper(opts)).mode, 'reused');
  assert.equal(registrations.length, 10);
});

test('wrong target, altered journal and conflicting prior records fail closed', async t => {
  const { opts, inventory, actions, graph } = setup(t);
  await assert.rejects(syncPaper({ ...opts, inventoryTarget: { ...opts.inventoryTarget, host: 'other' } }), /inventory connection/);
  assert.equal(inventory.length, 0);
  await syncPaper(opts);
  graph.values().next().value.properties.title = 'changed';
  await assert.rejects(syncPaper(opts), /object mismatch/);
  inventory[0].properties.title = 'changed';
  await assert.rejects(syncPaper(opts), /Inventory checkpoint conflict/);
  const db = new DatabaseSync(join(opts.dir, 'paper.sqlite'));
  db.exec("UPDATE samples SET payload='{}' WHERE sequence=1");
  db.close();
  await assert.rejects(syncPaper(opts), /Invalid paper journal/);
  assert.equal(actions.length, 1);
});

test('missing links and mismatched lineage never produce a receipt', async t => {
  const { opts } = setup(t);
  opts.client.linked = async () => [];
  await assert.rejects(syncPaper(opts), /link mismatch/);
  const second = setup(t).opts;
  const serve = second.client.service;
  second.client.service = (name, input) => name === 'trace_object_lineage' ? { records: [] } : serve(name, input);
  await assert.rejects(syncPaper(second), /Missing paper lineage/);
});
