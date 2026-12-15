import assert from 'node:assert/strict';
import { test } from 'node:test';
import { collectDomain } from '../integrations/domain-collectors.mjs';
import { ensureDomainPipelines } from '../integrations/domain-sync.mjs';
import { PAPER_TYPES, paperManifest } from '../integrations/paper-projection.mjs';
import { DOMAIN_RELATIONS } from '../ontology/index.mjs';
import { paperCheckpoint } from './fixtures/paper-checkpoint.mjs';

test('checkpoint projections preserve both strategies and isolate benchmark fills from real orders', () => {
  const summary = paperCheckpoint();
  summary.strategies[0].latest.privateAccount = 'not-in-the-projection';
  const manifest = paperManifest(summary);
  const run = collectDomain('Trading', manifest);
  assert.equal(run.complete, false);
  assert.equal(run.rows.length, 25);
  assert.deepEqual(run.inputs.map(i => i.name), PAPER_TYPES);
  assert.ok(run.inputs.every(i => i.status === 'ok'));
  assert.ok(run.rows.every(row => row.key.startsWith('src:paper:') && row.key.includes(summary.evidenceDigest)));
  assert.doesNotMatch(JSON.stringify(manifest), /privateAccount|not-in-the-projection/);
  assert.ok(!Object.hasOwn(manifest.records, 'Order') && !Object.hasOwn(manifest.records, 'Fill'));
  assert.ok(manifest.records.TradingOpportunity.every(o => o.benchmark));
  const edges = DOMAIN_RELATIONS.filter(r => PAPER_TYPES.includes(r.type));
  assert.equal(edges.length, 9);
  for (const edge of edges) {
    for (const row of run.rows.filter(r => r.kind === edge.type)) {
      assert.ok(run.rows.some(r => r.kind === edge.to && r.key === row.properties[edge.key]), edge.link);
    }
  }
  const next = collectDomain('Trading', paperManifest({ ...summary, evidenceDigest: 'c'.repeat(64) }));
  assert.ok(next.rows.every(r => !run.rows.some(old => old.key === r.key)));
});

test('a checkpoint cannot claim early acceptance or report late evidence as a prior fill', () => {
  const summary = paperCheckpoint();
  for (const failed of [{ startedAt: null }, { terminal: true }, { accepted: true }, { validScans: 0 }]) {
    assert.throws(() => paperManifest({ ...summary, ...failed }), /Invalid or unstarted/);
  }
  const strategy = summary.strategies[0];
  strategy.latest.openedAt = summary.startedAt;
  assert.throws(() => paperManifest(summary), /Inconsistent/);
  strategy.latest = null;
  assert.throws(() => paperManifest(summary), /Missing completed/);
  strategy.benchmarkRoundTrips = strategy.benchmarkNetUsdt = 0;
  assert.equal(paperManifest(summary).records.OpportunityOutcome.length, 1);
});

test('selecting paper pipelines never touches unrelated domain registrations', async () => {
  const calls = [];
  const client = { async service(method, input) { calls.push([method, input.name]); return input; } };
  const domains = ['Trading'];
  await assert.rejects(ensureDomainPipelines(client, { domains, types: ['PaperSession', 'Dataset'] }), /selection/);
  await assert.rejects(ensureDomainPipelines(client, { domains, types: [] }), /selection/);
  assert.equal(calls.length, 0);
  const registered = await ensureDomainPipelines(client, { domains, types: PAPER_TYPES });
  assert.deepEqual([...registered.keys()], PAPER_TYPES);
  assert.deepEqual(calls, PAPER_TYPES.flatMap(kind => [
    ['register_data_connection', 'domain.' + kind], ['register_pipeline', 'domain.' + kind],
  ]));
});
