import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { document } from '../ontology/index.mjs';
import { domainQueryFor } from '../integrations/domain-sync.mjs';
import { receiveMarket, writeMarketSnapshot } from '../integrations/market-reception.mjs';
import { syncMarket } from '../integrations/market-actions.mjs';

async function setup(t, overrides = {}) {
  const base = mkdtempSync(join(tmpdir(), 'market-actions-'));
  t.after(() => rmSync(base, { recursive: true, force: true }));
  const dir = join(base, 'sample');
  const sample = await receiveMarket({ markets: ['ethereum'], fetchImpl: async (_, { body }) => {
    const { method } = JSON.parse(body);
    const result = {
      eth_chainId: '0x1', eth_getBlockByNumber: { number: '0x40', hash: '0x' + 'a'.repeat(64) },
      eth_getLogs: [], eth_call: '0x' + '0'.repeat(24) + '88e6a0c2ddd26feeb64f039a2c41296fcb3f5640',
    }[method];
    return Response.json({ id: 1, jsonrpc: '2.0', result });
  } });
  if (overrides.scope) sample.data.scope = sample.trading.scope = overrides.scope;
  writeMarketSnapshot(dir, sample);
  const inventory = [], emitted = new Map(), calls = [];
  const conn = Object.keys({ ...sample.trading.records, ...sample.data.records }).map(type => ({
    name: 'domain.' + type, kind: 'postgres_readonly', syncMode: 'snapshot', datasource: type + 'Source',
    secretRef: 'inventory-reader', config: { query: domainQueryFor(type) },
  }));
  const client = {
    organization: 'monday', ontology: 'MondayV2',
    async query({ where }) {
      const item = emitted.get(Object.values(where)[0]);
      return { items: item ? [item] : [] };
    },
    async linked(ref, link) {
      const id = emitted.get(ref.id).properties[link + 'Ref'];
      return emitted.has(id) ? [emitted.get(id)] : [];
    },
    async service(name, input) {
      switch (name) {
        case 'raw_definition': return overrides.document ?? document;
        case 'validate_action': return { valid: true };
        case 'list_data_connections': return { items: conn };
        case 'list_pipelines': return { items: conn.map(c => ({
          id: c.name, name: c.name, version: '1.0.0', targetDatasource: c.datasource,
          definition: { fullSyncBehavior: overrides.mode ?? 'upsert', inputs: [{ alias: 'rows', connectionName: c.name }], steps: [] },
        })) };
        case 'capture_input_snapshot': return { id: input.connectionName + '-snapshot' };
        case 'run_pipeline': {
          const kind = input.pipelineId.slice(7);
          for (const row of inventory.filter(x => x.kind === kind)) {
            emitted.set(row.key, { ref: { type: kind, id: row.key }, properties: structuredClone(row.properties) });
          }
          return { id: input.pipelineId + '-build', state: 'succeeded', emittedRows: 1, quarantinedRows: 0 };
        }
        case 'trace_object_lineage': return { records: overrides.noLineage ? [] : [
          { pipelineName: 'domain.' + input.object.type, outcome: 'emitted' },
        ] };
        default: assert.fail(name);
      }
    },
    async apply(action, input) {
      calls.push(action);
      if (action === 'RelateDomainRecords') return;
      const { datasetVersion, ...properties } = input;
      if (datasetVersion) properties.datasetVersionRef = datasetVersion.id;
      const ref = { type: datasetVersion ? 'DataQualityReport' : 'ExecutionVenue', id: input.venueId ?? input.reportId };
      if (!overrides.dropReport || !datasetVersion) emitted.set(ref.id, { ref, properties });
    },
  };
  const execSql = async sql => {
    if (sql.startsWith('SELECT')) return JSON.stringify(inventory);
    const payload = JSON.parse(Buffer.from(sql.match(/decode\('([^']+)'/)[1], 'base64'));
    assert.equal(payload.complete, false);
    inventory.push(...payload.rows);
    return JSON.stringify({ runId: payload.runId });
  };
  return { apply: true, client, execSql, dir, inventory, emitted, calls };
}

test('offline planning, chain registration and negative coverage reports are replayable', async t => {
  const opts = await setup(t);
  assert.equal((await syncMarket({ dir: opts.dir })).records, 5);
  assert.equal(opts.inventory.length, 0);
  const result = await syncMarket(opts);
  assert.equal(result.pipelines.length, 5);
  assert.deepEqual(opts.calls, ['RelateDomainRecords', 'RelateDomainRecords', 'RegisterExecutionVenue', 'RegisterDataQualityReport']);
  const [chain, report] = result.actions.map(a => opts.emitted.get(a.id).properties);
  assert.equal(chain.venueId, 'venue:chain:eip155:1');
  assert.equal(chain.status, 'unknown');
  assert.equal(report.result, 'fail');
  assert.equal(report.datasetVersionRef, result.snapshots[0]);
  const replay = await syncMarket(opts);
  assert.equal(replay.inventory.length, 0);
  assert.ok(replay.actions.every(a => a.reused));
  assert.equal(opts.calls.filter(a => a.startsWith('Register')).length, 2);
});

test('refuses stale writes or collisions before changing stored facts', async t => {
  const opts = await setup(t);
  const first = await syncMarket(opts);
  const chain = opts.emitted.get(first.actions[0].id).properties;
  chain.status = 'active';
  await assert.rejects(syncMarket(opts), /Governance key collision/);
  chain.status = 'unknown';
  const instrument = opts.inventory.find(x => x.kind === 'Instrument');
  instrument.properties.symbol = 'newer';
  instrument.observed_at = '2099-01-01T00:00:00Z';
  await assert.rejects(syncMarket(opts), /Stale market metadata/);
  opts.inventory.find(x => x.kind === 'DatasetVersion').properties.title = 'corrupt';
  instrument.properties.symbol = 'WETH\/USDC';
  await assert.rejects(syncMarket(opts), /Immutable snapshot collision/);
  assert.equal(opts.inventory.length, 5);
});

test('rejects schema, target, source or pipeline drift before inventory writes', async t => {
  for (const overrides of [{ scope: 'other' }, { mode: 'replace' }, { document: { ...document, version: '7.0.0' } }, { wrongOwner: true }]) {
    const opts = await setup(t, overrides);
    if (overrides.wrongOwner) opts.client.organization = 'different';
    await assert.rejects(syncMarket(opts), /Unexpected/);
    assert.equal(opts.inventory.length, 0);
    assert.equal(opts.calls.length, 0);
  }
});

test('source lineage is required before governance and a missing Action readback fails', async t => {
  const missing = await setup(t, { noLineage: true });
  await assert.rejects(syncMarket(missing), /Missing lineage/);
  assert.ok(!missing.calls.includes('RegisterDataQualityReport'));
  await assert.rejects(syncMarket(await setup(t, { dropReport: true })), /Governance readback mismatch/);
});
