import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../ontology/index.mjs';
import { domainQueryFor } from '../integrations/domain-sync.mjs';
import { receiveMarket, writeMarketSnapshot } from '../integrations/market-reception.mjs';
import { syncMarket } from '../integrations/market-actions.mjs';

async function setup(t, overrides = {}) {
  const base = mkdtempSync(join(tmpdir(), 'market-actions-'));
  t.after(() => rmSync(base, { recursive: true, force: true }));
  const dir = join(base, 'sample');
  const sample = await receiveMarket({ markets: overrides.markets ?? ['ethereum'], fetchImpl: async (url, { body }) => {
    if (url.includes('hyperliquid.xyz')) {
      return Response.json([{ coin: 'ETH', tid: 123, time: 1767225600000, px: '1000', sz: '1', side: 'A' }]);
    }
    if (url.includes('kalshi.com')) {
      return Response.json(url.includes('/trades') ? { trades: [{
        ticker: 'KXETH-1', trade_id: 'T-123', created_time: '2026-01-01T00:00:00Z',
        taker_outcome_side: 'yes', yes_price_dollars: '0.35', count_fp: '1',
      }] } : { market: { ticker: 'KXETH-1', market_type: 'binary', event_ticker: 'KXETH',
        rules_primary: 'Test rule', close_time: '2026-01-02T00:00:00Z' } });
    }
    if (!body) {
      if (url.includes('/trades')) return Response.json([{ trade_id: 1, time: '2026-01-01T00:00:00Z', side: 'buy', price: '10', size: '1' }]);
      return Response.json({ id: 'ETH-USD', base_currency: 'ETH', quote_currency: 'USD',
        trading_disabled: false, cancel_only: false, quote_increment: '0.01', base_increment: '0.01' });
    }
    if (overrides.markets) t.mock.timers.tick(1000);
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
  const inventoryTarget = { host: 'localhost', port: 5432, database: 'inventory' };
  const conn = Object.keys({ ...sample.trading.records, ...sample.data.records }).map(type => ({
    name: 'domain.' + type, kind: 'postgres_readonly', syncMode: 'snapshot', datasource: type + 'Source',
    secretRef: 'inventory-reader', config: { ...inventoryTarget, query: domainQueryFor(type) },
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
          { pipelineName: 'domain.' + input.object.type, outcome: 'emitted',
            buildId: 'domain.' + input.object.type + '-build', inputSnapshotId: 'domain.' + input.object.type + '-snapshot',
            ...overrides.lineage },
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
    for (const row of payload.rows) {
      const prior = inventory.find(item => item.kind === row.kind && item.key === row.key);
      if (prior) Object.assign(prior, row);
      else inventory.push(row);
    }
    return JSON.stringify({ runId: payload.runId });
  };
  return { apply: true, client, execSql, inventoryTarget, dir, inventory, emitted, calls };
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
  assert.equal(chain.chainId, 'eip155:1');
  assert.equal(chain.networkFamily, 'evm');
  assert.equal(report.result, 'fail');
  assert.equal(report.datasetVersionRef, result.snapshots[0]);
  const replay = await syncMarket(opts);
  assert.equal(replay.inventory.length, 0);
  assert.ok(replay.actions.every(a => a.reused));
  assert.equal(opts.calls.filter(a => a.startsWith('Register')).length, 2);
});

test('the split profile pins both Trading readers and keeps all three Data readers unchanged', async t => {
  const opts = await setup(t);
  const { items } = await opts.client.service('list_data_connections');
  for (const connection of items) {
    if (['domain.ExecutionVenue', 'domain.Instrument'].includes(connection.name)) {
      connection.secretRef = 'monday-inventory-reader';
    }
  }
  await assert.rejects(syncMarket(opts), /Unexpected market pipeline/);
  await assert.rejects(syncMarket({ ...opts, readerProfile: 'unknown' }), /MONDAY_READER_PROFILE/);
  opts.readerProfile = 'monday-split';
  for (const connection of items) {
    const saved = connection.secretRef;
    connection.secretRef = saved === 'inventory-reader' ? 'monday-inventory-reader' : 'inventory-reader';
    await assert.rejects(syncMarket(opts), /Unexpected market pipeline/);
    connection.secretRef = saved;
  }
  assert.equal(opts.inventory.length, 0);
  assert.equal(opts.calls.length, 0);
  assert.equal((await syncMarket(opts)).pipelines.length, 5);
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
  await assert.rejects(setup(t, { scope: 'market:base' }), /Unexpected market scope/);
  for (const overrides of [{ mode: 'replace' }, { document: { ...document, version: '7.0.0' } }, { wrongOwner: true }]) {
    const opts = await setup(t, overrides);
    if (overrides.wrongOwner) opts.client.organization = 'different';
    await assert.rejects(syncMarket(opts), /Unexpected/);
    assert.equal(opts.inventory.length, 0);
    assert.equal(opts.calls.length, 0);
  }
});

test('the 2.1 productKind constraint rejects an event contract before any inventory write', async t => {
  const opts = await setup(t, { markets: ['hyperliquid', 'kalshi'] });
  // Reproduce only the released 2.1 enum. Keep the digest check and local 2.2 validation intact.
  const prior = structuredClone(document);
  prior.version = '2.1.0';
  const instrument = prior.objectTypes.find(type => type.apiName === 'Instrument');
  instrument.properties.productKind.schema.enum = ['spot', 'perpetual', 'future', 'option', 'other'];
  const legacy = new Ontology(prior);
  const service = opts.client.service;
  opts.client.service = async (name, input) => {
    if (name === 'raw_definition') {
      const parse = Ontology.prototype.parseObject;
      t.mock.method(Ontology.prototype, 'parseObject', function (ref, properties) {
        return parse.call(ref.type === 'Instrument' ? legacy : this, ref, properties);
      });
    }
    return service(name, input);
  };
  await assert.rejects(syncMarket(opts), /productKind/);
  assert.deepEqual(opts.inventory, []);
  assert.deepEqual(opts.calls, []);
});

test('source lineage is required before governance and a missing Action readback fails', async t => {
  const missing = await setup(t, { noLineage: true });
  await assert.rejects(syncMarket(missing), /Missing lineage/);
  assert.ok(!missing.calls.includes('RegisterDataQualityReport'));
  await assert.rejects(syncMarket(await setup(t, { dropReport: true })), /Governance readback mismatch/);
});

test('rejects a different inventory writer before any source or governance write', async t => {
  for (const change of [{ host: 'other' }, { port: 5433 }, { database: 'other' }]) {
    const opts = await setup(t);
    Object.assign(opts.inventoryTarget, change);
    await assert.rejects(syncMarket(opts), /Unexpected market pipeline/);
    assert.equal(opts.inventory.length, 0);
    assert.equal(opts.calls.length, 0);
  }
});

test('historical emissions cannot verify the current build or input snapshot', async t => {
  for (const lineage of [{ buildId: 'old-build' }, { inputSnapshotId: 'old-snapshot' }]) {
    const opts = await setup(t, { lineage });
    await assert.rejects(syncMarket(opts), /Missing lineage/);
    assert.ok(!opts.calls.some(action => action.startsWith('Register')));
  }
});

test('only the owning market observation determines whether metadata is stale', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-01-01T00:00:00Z') });
  const opts = await setup(t, { markets: ['coinbase', 'ethereum'] });
  const instrument = { kind: 'Instrument', key: 'src:market:eip155:1:uniswap-v3:0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640',
    properties: { symbol: 'old' }, observed_at: '2026-01-01T00:00:01Z' };
  opts.inventory.push(instrument);
  await syncMarket(opts);
  assert.equal(instrument.properties.symbol, 'WETH/USDC');
  const earlier = opts.inventory.find(row => row.kind === 'Instrument' && row.key.includes('coinbase'));
  earlier.properties.symbol = 'newer';
  earlier.observed_at = instrument.observed_at;
  await assert.rejects(syncMarket(opts), /Stale market metadata/);
});

test('DEX order books and prediction trades keep their own coverage without registering chains', async t => {
  const opts = await setup(t, { markets: ['hyperliquid', 'kalshi'] });
  const result = await syncMarket(opts);
  assert.equal(result.records, 10);
  assert.deepEqual(result.chainIds, []);
  assert.deepEqual(result.actions.map(a => a.action), ['RegisterDataQualityReport', 'RegisterDataQualityReport']);
  const versions = opts.inventory.filter(r => r.kind === 'DatasetVersion').map(r => r.properties);
  assert.deepEqual(versions.map(v => JSON.parse(v.lineage).eventId).sort(), ['123', 'T-123']);
  assert.ok(versions.every(v => v.coverageFrom === v.coverageTo && Date.parse(v.coverageFrom) === 1767225600000));
  assert.deepEqual(opts.inventory.filter(r => r.kind === 'Dataset').map(v => v.properties.assetClass).sort(),
    ['crypto-perpetual', 'event-contract']);
});

test('keeps prior chain registrations untyped and rejects conflicting network identities', async t => {
  const opts = await setup(t);
  const { actions: [chain] } = await syncMarket(opts);
  const legacy = opts.emitted.get(chain.id).properties;
  delete legacy.chainId;
  delete legacy.networkFamily;
  const replay = await syncMarket(opts);
  assert.equal(replay.actions[0].reused, true);
  assert.deepEqual(replay.actions[0].unprojected, ['chainId', 'networkFamily']);
  assert.equal(legacy.chainId, undefined);
  assert.equal(opts.calls.filter(a => a === 'RegisterExecutionVenue').length, 1);
  Object.assign(legacy, { chainId: 'eip155:56', networkFamily: 'evm' });
  await assert.rejects(syncMarket(opts), /Governance key collision/);
});
