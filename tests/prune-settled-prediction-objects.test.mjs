import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import test from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { streamBatchSchema } from '@mdn-foundry/engine/packages/runtime/inbound-listeners.js';
import { Indexing } from '@mdn-foundry/engine/packages/runtime/indexing.js';
import { queryFields, querySchema } from '@mdn-foundry/engine/packages/runtime/objects.js';
import { matchesPredicate } from '@mdn-foundry/engine/packages/runtime/query-filter.js';
import { supportsStoredPredicate } from '@mdn-foundry/engine/packages/runtime/stored-query.js';
import { unifiedClient } from '../lib/foundry-target.mjs';
import { document } from '../solution-v3/ontology/index.mjs';
import { parsePruneArgs, pruneSettledPredictionObjects } from '../scripts/prune-settled-prediction-objects.mjs';

const model = new Ontology(document);
const nowMs = Date.parse('2026-12-31T12:00:00.000Z');
const old = '2026-12-17T12:00:00.000Z';
const atCutoff = '2026-12-24T12:00:00.000Z';
const future = '2027-01-01T12:00:00.000Z';
const stages = ['OpportunityLeg', 'Opportunity', 'MarketRegime', 'Market', 'Instrument', 'Underlying'];
const counts = n => Object.fromEntries(stages.map(type => [type, n]));
const money = { assetId: 'USD', amount: '1' };
const evidenceDigest = 'a'.repeat(64);

function row(type, id, properties = {}) {
  return { ref: { type, id }, properties: { [model.object(type).primaryKey]: id, title: type,
    ...(type === 'EvaluationReport' && { markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      studyRef: 'report-study' }), ...properties } };
}

// Exercise the actual projector key variants, including NBA without an
// expectedResolutionAt, and Polymarket with an explicit resolution.
function event(tag = 'nba', game = 'game-1') {
  const nba = tag === 'nba';
  const u = 'src:underlying:' + tag + ':' + game;
  const i = (nba ? 'src:instrument:nba:' : 'src:inst:poly:') + game + ':yes';
  const m = (nba ? 'src:market:polymarket:' : 'src:market:poly:') + game + ':yes';
  const r = (nba ? 'src:regime:polymarket:' : 'src:regime:poly:') + game + ':yes';
  const o = 'src:opp:' + tag + ':' + game + ':yes';
  const l = 'src:oppleg:' + tag + ':' + game + ':yes:0';
  const rows = [
    row('Underlying', u, { kind: 'world_event', assetClass: 'prediction_market', symbol: 'GAME',
      ...(!nba ? { expectedResolutionAt: old } : {}) }),
    row('Instrument', i, { productKind: 'prediction_outcome', underlyingRef: u, status: nba ? 'settled' : 'delisted',
      ...(!nba && { predictionSpec: { eventId: game, marketId: m, outcomeId: 'yes', resolutionState: 'resolved' } }) }),
    row('Market', m, { venueRef: 'src:market:polymarket', instrumentRef: i, status: nba ? 'halted' : 'trading' }),
    row('MarketRegime', r, { marketRef: m, regimeState: 'normal', eventAt: old, knownAt: old,
      sourceSystem: 'test', evidenceDigest }),
    row('Opportunity', o, {
      paradigm: 'prediction_parity', opportunityFamily: 'prediction_arb', executable: false, detectedAt: old,
      knownAt: old, evidenceDigest, isBenchmark: true, principal: money, estimatedEdgeBps: 0, estimatedCostBps: 0,
      costCoverage: 'complete', costBreakdown: { totalCostBps: 0, coverage: 'complete' },
    }),
    row('OpportunityLeg', l, { opportunityRef: o, marketRef: m, legIndex: 0, side: 'buy',
      entryAt: old, size: money, entryPrice: '0.5' }),
  ];
  for (const entry of rows) model.parseObject(entry.ref, entry.properties);
  return { u, i, m, r, o, l, rows };
}

// Exercise real scoped Foundry requests, projection paths, streaming schema and
// tombstone mapping. Only the HTTP transport and storage are in memory.
function engine(rows, { pageSize = 100, submit, status, onApplied, queryOverride } = {}) {
  const objects = new Map(rows.map(item => [item.ref.id, item]));
  const indexing = new Indexing(null);
  const graph = {
    model, async lockWrites() {},
    async ingestBatch(changes) {
      for (const { ref, properties } of changes) {
        assert.equal(properties, null);
        assert.equal(objects.get(ref.id)?.ref.type, ref.type);
        objects.delete(ref.id);
      }
    },
  };
  const calls = [];
  const queries = [];
  let batch;
  let id;
  const client = unifiedClient({
    baseUrl: 'https://foundry.invalid', token: 'test-only',
    async fetchImpl(url, init) {
      const { query, organization, ontology, _organization, _ontology, ...body } = JSON.parse(init.body);
      assert.equal(organization ?? _organization, 'monday');
      assert.equal(ontology ?? _ontology, 'MondayV3');
      if (url.endsWith('/ontology/query')) {
        const { type, cursor, select, limit } = querySchema.parse(query);
        for (const field of queryFields(query)) model.propertyPath(type, field);
        if (select.includes('predictionMetricsJson')) {
          assert.ok(query.filter && supportsStoredPredicate(query.filter));
        }
        queries.push(query);
        const override = queryOverride?.(query);
        if (override) return override;
        const offset = Number(cursor ?? 0);
        const end = offset + Math.min(pageSize, limit);
        const all = [...objects.values()].filter(o => o.ref.type === type
          && (!query.filter || matchesPredicate(query.filter, o.properties)));
        const items = all.slice(offset, end).map(({ ref, properties }) => ({
          ref, properties: Object.fromEntries(select.map(k =>
            [k, k.split('.').reduce((p, key) => p?.[key], properties) ?? null])),
        }));
        return Response.json({ items, ...(end < all.length ? { cursor: String(end) } : {}) });
      }
      if (url.endsWith('/submit_stream_batch')) {
        batch = streamBatchSchema.parse(body);
        assert.deepEqual(batch.rows, []);
        assert.equal(batch.mode, 'stream');
        assert.equal(batch.onRowError, 'fail');
        assert.ok(batch.deleted.length > 0);
        calls.push(batch.source);
        id = 'tx-' + batch.source;
        return submit?.(batch, id) ?? Response.json({ id });
      }
      assert.ok(url.endsWith('/index_status'));
      assert.deepEqual(body, { id });
      calls.push('index_status ' + id);
      const result = status?.(batch, id);
      if (result) return Response.json(result);
      const n = await indexing.applyWithRowQuarantine(graph, batch, id);
      assert.equal(n, batch.deleted.length);
      onApplied?.(objects, batch);
      return Response.json({ id, source: batch.source, state: 'applied' });
    },
  });
  return {
    objects, calls, queries,
    run: (args = [], extra = {}) => pruneSettledPredictionObjects(parsePruneArgs(args, {}), {
      getClient: () => client, nowMs, ...extra,
    }),
  };
}

test('default preview exhausts pages, gives exact IDs, and never writes', async () => {
  const a = event();
  const b = event('poly', 'game-2');
  const recent = event('nba', 'game-3');
  recent.rows[3].properties.eventAt = atCutoff;
  const client = engine([...recent.rows, ...a.rows, ...b.rows], { pageSize: 1 });
  const receipt = await client.run();
  assert.equal(receipt.dryRun, true);
  assert.equal(receipt.cutoff, atCutoff);
  assert.equal(receipt.maxDelete, 500);
  assert.deepEqual(receipt.eligibleCounts, counts(2));
  assert.deepEqual(receipt.deletedCounts, counts(0));
  assert.deepEqual(receipt.protectedSkipped, counts(0));
  for (const type of stages) {
    assert.deepEqual(receipt.candidates[type].sort(), [a, b].map(e => e.rows.find(r => r.ref.type === type).ref.id).sort());
  }
  assert.deepEqual(receipt.transactions, []);
  assert.deepEqual(client.calls, []);
  assert.equal(client.objects.size, 18);
  assert.ok(client.queries.some(q => q.type === 'Underlying' && q.cursor === '2'));
  assert.deepEqual((await client.run(['--dry-run', '--older-than-days', '14'])).eligibleCounts, counts(0));
});

test('both receipt ID formats, pending -> applied and absence precede each parent, replay is a no-op', async () => {
  const a = event(), b = event('poly', 'second');
  let pending = true;
  const client = engine([...a.rows, ...b.rows], {
    submit: (batch, id) => batch.source === 'OpportunityLegSource' ? Response.json({ transactionId: id }) : null,
    status: () => {
      if (pending) { pending = false; return { state: 'pending' }; }
    },
  });
  const receipt = await client.run(['--apply']);
  assert.equal(receipt.dryRun, false);
  assert.deepEqual(receipt.deletedCounts, counts(2));
  assert.equal(client.objects.size, 0);
  const expected = stages.flatMap(t => [t + 'Source', 'index_status tx-' + t + 'Source']);
  expected.splice(1, 0, expected[1]);
  assert.deepEqual(client.calls, expected);
  assert.deepEqual(receipt.transactions.map(t => [t.source, t.state]), stages.map(t => [t + 'Source', 'applied']));
  assert.equal(new Set(receipt.transactions.map(t => t.batchId)).size, 6);
  assert.deepEqual((await client.run(['--apply'])).transactions, []);
  assert.deepEqual(client.calls, expected);
});

test('protection reaches the entire event via mandate, position, group, review, study, report and program references', async () => {
  const a = event();
  const flat = row('Position', 'flat', { side: 'flat', quantity: '0.000', groupRef: 'group', marketRef: a.m });
  const cases = [
    [row('TradingMandate', 'mandate', { state: 'RetirementRequested', desiredState: 'retired', targetMarketRefs: [a.m] })],
    [row('TradingMandate', 'mandate', { state: 'Retired', observedState: 'active', targetMarketRefs: [a.m] })],
    [row('Position', 'long', { side: 'long', quantity: '1', marketRef: a.m })],
    [row('Position', 'tiny', { side: 'flat', quantity: '0.00000000000000001', marketRef: a.m })],
    [flat, row('PositionGroup', 'group', { state: 'Unwinding' })],
    [row('OperationalReview', 'review', { status: 'pending_review', targetId: a.o })],
    [row('OperationalReview', 'review', { status: 'investigating', marketRegimeRef: a.r })],
    [flat, row('OperationalReview', 'review', { status: 'investigating', positionRef: 'flat' })],
    [row('Study', 'study', { state: 'Planning', inputSnapshotResourceIds: [a.i] })],
    [row('Study', 'study', { state: 'Executing', forwardPlanJson: JSON.stringify({ nested: [{ ref: a.l }] }) })],
    [row('EvaluationReport', 'report', { modelArtifactResourceId: a.u })],
    [row('EvaluationReport', 'report', { dataClassification: { sensitivity: 'PUBLIC', compartments: [] },
      predictionMetricsJson: JSON.stringify({ marketRefs: [a.m] }) })],
    [row('PlaybookProgram', 'play', { targetUnderlyingRefs: [a.u] }), row('EvaluationReport', 'report', { programRef: 'play' })],
    [row('SettlementUnit', 'unit', { underlyingRef: a.u })],
  ];
  for (const protectors of cases) {
    const client = engine([...a.rows, ...protectors]);
    const receipt = await client.run(['--apply']);
    assert.deepEqual(receipt.protectedSkipped, counts(1), JSON.stringify(protectors));
    assert.deepEqual(receipt.eligibleCounts, counts(0));
    assert.deepEqual(client.calls, []);
  }
  const inactive = engine([...a.rows, flat, row('PositionGroup', 'group', { state: 'Closed' }),
    row('TradingMandate', 'mandate', { state: 'Retired', observedState: 'retired', desiredState: 'retired', targetMarketRefs: [a.m] }),
    row('OperationalReview', 'review', { status: 'resolved', targetId: a.o }),
    row('Study', 'study', { state: 'Stopped', inputSnapshotResourceIds: [a.m] })]);
  assert.deepEqual((await inactive.run()).eligibleCounts, counts(1));
});

test('only a complete, old prediction graph is removable, including on a mixed canonical inventory', async () => {
  const valid = event();
  const retained = [
    ...['BTC', 'ETH'].map(symbol => row('Underlying', 'src:underlying:' + symbol, { kind: 'crypto_asset', assetClass: 'crypto' })),
    row('Market', 'src:market:mkt:binance:perp:BTCUSDT', { status: 'delisted', instrumentRef: 'btc', venueRef: 'src:market:binance' }),
    row('Instrument', 'btc', { underlyingRef: 'src:underlying:BTC', status: 'delisted', productKind: 'perpetual' }),
    row('Underlying', 'gov:underlying:nba:legacy', { kind: 'world_event', assetClass: 'prediction_market', expectedResolutionAt: old }),
    row('ExecutionVenue', 'src:market:polymarket'), row('SettlementUnit', 'src:unit:USD'),
    row('RiskPolicy', 'gov:risk:all'), row('Portfolio', 'gov:portfolio:all'),
  ];
  const mutations = [
    e => { e.rows[0].properties.kind = 'crypto_asset'; },
    e => { e.rows[0].properties.assetClass = 'crypto'; },
    e => { e.rows[1].properties.productKind = 'perpetual'; },
    e => { e.rows[2].properties.venueRef = 'src:market:bybit'; },
    e => { e.rows[0].properties.expectedResolutionAt = future; },
    e => { e.rows[1].properties.predictionSpec = { closesAt: future }; },
    e => { e.rows[3].properties.eventAt = 'invalid'; },
    e => { e.rows[4].properties.executable = true; },
    e => { e.rows[4].properties.mandateRef = 'absent-mandate'; },
    e => { e.rows[1].properties.status = 'trading'; e.rows[2].properties.status = 'trading'; },
    e => { e.rows.push(row('OpportunityLeg', 'gov:leg:preserve', { opportunityRef: e.o, marketRef: e.m, entryAt: old })); },
    e => { e.rows.push(row('Market', e.m + ':still-live', { instrumentRef: e.i, venueRef: 'src:market:binance' })); },
  ];
  for (const [index, mutate] of mutations.entries()) {
    const e = event('nba', 'other-' + index);
    mutate(e);
    retained.push(...e.rows);
  }
  const client = engine([...valid.rows, ...retained]);
  assert.deepEqual((await client.run(['--apply'])).deletedCounts, counts(1));
  assert.deepEqual([...client.objects.keys()].sort(), retained.map(r => r.ref.id).sort());
});

test('shared outcome peers, multi-market legs and a late-page protected market pin the entire event', async () => {
  const a = event(), b = event('poly', 'second');
  a.rows[1].properties.parityPeerRefs = [b.i];
  b.rows[1].properties.parityPeerRefs = [a.i];
  const mandate = row('TradingMandate', 'second', { targetMarketRefs: [b.m], state: 'LiveGuarded' });
  const client = engine([...a.rows, ...b.rows, row('TradingMandate', 'first'), mandate], { pageSize: 1 });
  assert.deepEqual((await client.run(['--apply'])).protectedSkipped, counts(2));
  assert.deepEqual(client.calls, []);
  delete a.rows[1].properties.parityPeerRefs;
  delete b.rows[1].properties.parityPeerRefs;
  a.rows.push(row('OpportunityLeg', a.l + ':second', { opportunityRef: a.o, marketRef: b.m, entryAt: old }));
  const mixed = engine([...a.rows, ...b.rows, mandate]);
  assert.deepEqual((await mixed.run()).protectedSkipped, { ...counts(2), OpportunityLeg: 3 });
});

test('legless NCAA forecasts follow their settled instrument and open mandates', async () => {
  const suffix = 'ncaaw:2026-12-17:1234';
  const u = 'src:underlying:' + suffix;
  const i = 'src:instrument:' + suffix + ':away';
  const m = 'src:market:model:' + suffix + ':away';
  const rows = [
    row('Underlying', u, { kind: 'world_event', assetClass: 'prediction_market', expectedResolutionAt: old }),
    row('Instrument', i, { productKind: 'prediction_outcome', underlyingRef: u, status: 'settled' }),
    row('Market', m, { instrumentRef: i, venueRef: 'src:market:espn-d1-model-reference', status: 'trading' }),
    row('MarketRegime', 'src:regime:model:' + suffix + ':away', { marketRef: m, eventAt: old }),
    row('Opportunity', 'src:opp:' + suffix + ':away', { paradigm: 'prediction_parity', executable: false, detectedAt: old }),
  ];
  const expected = { ...counts(1), OpportunityLeg: 0 };
  const pinned = engine([...rows, row('TradingMandate', 'mandate', { targetMarketRefs: [m], state: 'Draft' })]);
  assert.deepEqual((await pinned.run()).protectedSkipped, expected);
  assert.deepEqual((await engine(rows).run(['--apply'])).deletedCounts, expected);
});

test('global cap defers whole events and invalid or ambiguous CLI flags fail closed', async () => {
  const rows = [...event().rows, ...event('poly', 'second').rows];
  const client = engine(rows);
  assert.deepEqual((await client.run(['--apply', '--max-delete', '5'])).deletedCounts, counts(0));
  assert.deepEqual(client.calls, []);
  const one = await client.run(['--apply', '--max-delete', '7']);
  assert.deepEqual(one.eligibleCounts, counts(2));
  assert.deepEqual(one.deletedCounts, counts(1));
  assert.equal(client.objects.size, 6);
  for (const args of [
    ['--max-delete', '0'], ['--max-delete', '1.5'], ['--max-delete', '1001'], ['--older-than-days', '-1'],
    ['--older-than-days', 'NaN'], ['--apply', '--dry-run'], ['--ontology', 'Other'], ['--unexpected'],
  ]) assert.throws(() => parsePruneArgs(args, {}));
});

test('503, absent or blank IDs, failed/canceled/malformed status, timeout or retained child abort before parents', async () => {
  const cases = [
    [{ submit: () => Response.json({ error: 'unavailable' }, { status: 503 }) }, /503/],
    [{ submit: () => Response.json({ state: 'applied' }) }, /missing transactionId/],
    [{ submit: () => Response.json({ transactionId: '  ' }) }, /missing transactionId/],
    [{ submit: () => Response.json({ id: 'tx', state: 'failed' }) }, /failed or mismatched/],
    [{ status: () => ({ state: 'failed' }) }, /state=failed/],
    [{ status: () => ({ state: 'canceled' }) }, /state=canceled/],
    [{ status: () => ({}) }, /state=unknown/],
    [{ status: () => ({ state: 'pending' }) }, /timeout/],
    [{ status: () => ({ state: 'applied', id: 'wrong' }) }, /Mismatched/],
    [{ status: () => ({ state: 'applied' }) }, /deletion not visible/],
  ];
  for (const [options, pattern] of cases) {
    const client = engine(event().rows, options);
    await assert.rejects(client.run(['--apply'], { timeoutMs: 0 }), error => {
      assert.match(error.message, pattern);
      assert.deepEqual(error.receipt.deletedCounts, counts(0));
      assert.equal(error.receipt.transactions.length, 1);
      return true;
    });
    assert.deepEqual(client.calls.filter(name => name.endsWith('Source') && !name.includes(' ')), ['OpportunityLegSource']);
    assert.equal(client.objects.size, 6);
  }
});

test('failed middle stage and concurrent protections stop parent batches with partial receipts', async () => {
  const a = event();
  const mid = engine(a.rows, { status: b => b.source === 'MarketRegimeSource' ? { state: 'failed' } : null });
  await assert.rejects(mid.run(['--apply']), error => {
    assert.deepEqual(error.receipt.deletedCounts, { ...counts(0), OpportunityLeg: 1, Opportunity: 1 });
    assert.deepEqual(error.receipt.transactions.map(t => t.state), ['applied', 'applied', 'failed']);
    return true;
  });
  assert.ok(mid.objects.has(a.m));
  for (const change of [
    objects => objects.set('new-review', row('OperationalReview', 'new-review', { status: 'investigating', targetId: a.o })),
    objects => objects.set('new-position', row('Position', 'new-position', { marketRef: a.m, side: 'long', quantity: '2' })),
    objects => objects.set(a.l + ':new', row('OpportunityLeg', a.l + ':new', { opportunityRef: a.o, marketRef: a.m, entryAt: old })),
    objects => { objects.get(a.u).properties.expectedResolutionAt = future; },
  ]) {
    const client = engine(structuredClone(a.rows), { onApplied: change });
    await assert.rejects(client.run(['--apply']), /changed during pruning/);
    assert.deepEqual(client.calls, ['OpportunityLegSource', 'index_status tx-OpportunityLegSource']);
    assert.ok(client.objects.has(a.o));
  }
});

test('missing, truncated, cyclic or unauthorized protection inventories abort before any submission', async () => {
  for (const result of [
    () => Response.json({}),
    () => Response.json({ items: [], truncated: true }),
    () => Response.json({ items: [row('Position', 'first')], cursor: 'loop' }),
    () => Response.json({ items: [{ ref: { type: 'Position', id: 'a' }, properties: {} }] }),
    () => Response.json({ error: 'denied' }, { status: 403 }),
  ]) {
    const client = engine(event().rows, { queryOverride: q => q.type === 'Position' ? result() : null });
    await assert.rejects(client.run(['--apply']), /inventory|identity|cursor|403/);
    assert.deepEqual(client.calls, []);
  }
});

test('only resolved and dismissed reviews release their targets', async () => {
  const a = event();
  for (const status of ['mitigated', 'hard_blocked', 'acknowledged', 'pending_review', 'investigating', 'new_state', null]) {
    const client = engine([...a.rows, row('OperationalReview', 'review', { status, targetId: a.r })]);
    assert.deepEqual((await client.run(['--apply'])).protectedSkipped, counts(1), status);
    assert.deepEqual(client.calls, []);
  }
  for (const status of ['resolved', 'dismissed']) {
    const client = engine([...a.rows, row('OperationalReview', 'review', { status, targetId: a.o })]);
    assert.deepEqual((await client.run()).eligibleCounts, counts(1));
  }
});

test('mitigated account and portfolio reviews reach flat mismatched positions and retired mandates', async () => {
  const a = event();
  const flat = row('Position', 'flat', { accountRef: 'account', side: 'flat', quantity: '0.00',
    reconciliationStatus: 'mismatch', marketRef: a.m });
  const retired = row('TradingMandate', 'retired', { state: 'Retired', observedState: 'retired', desiredState: 'retired',
    marginAccountRefs: ['other', 'account'], portfolioRef: 'portfolio', targetMarketRefs: [a.m] });
  for (const [targetType, targetId, ...links] of [
    ['MarginAccount', 'account', flat],
    ['MarginAccount', 'account', retired],
    ['Portfolio', 'portfolio', retired],
    ['Portfolio', 'portfolio', row('MarginAccount', 'account', { portfolioRef: 'portfolio' }), flat],
    ['Portfolio', 'portfolio', row('PositionGroup', 'group', { state: 'Closed', portfolioRef: 'portfolio' }),
      row('Position', 'grouped', { side: 'flat', quantity: '0', marketRef: a.m, groupRef: 'group' })],
  ]) {
    const review = row('OperationalReview', 'review', { status: 'mitigated', targetType, targetId });
    const client = engine([...a.rows, ...links, review]);
    assert.deepEqual((await client.run(['--apply'])).protectedSkipped, counts(1));
    assert.deepEqual(client.calls, []);
    review.properties.status = 'resolved';
    assert.deepEqual((await client.run()).eligibleCounts, counts(1));
  }
});

test('study parent and program references protect matched opportunities in both directions', async () => {
  const a = event();
  a.rows[4].properties.programRef = 'matched';
  const program = row('PlaybookProgram', 'matched', { studyRef: 'parent' });
  const stopped = row('Study', 'parent', { state: 'Stopped' });
  const client = engine([...a.rows, program, stopped,
    row('Study', 'active', { state: 'Executing', parentStudyRef: 'parent' })]);
  assert.deepEqual((await client.run(['--apply'])).protectedSkipped, counts(1));
  assert.deepEqual(client.calls, []);

  const reverse = engine([...a.rows, row('Study', 'parent', { state: 'Planning' }),
    row('Study', 'child', { state: 'Concluded', parentStudyRef: 'parent' }),
    row('PlaybookProgram', 'matched', { studyRef: 'child' })]);
  assert.deepEqual((await reverse.run()).protectedSkipped, counts(1));
});

test('mandates protect baseline targets, telemetry markets and matched programs transitively', async () => {
  const a = event(), b = event('poly', 'second');
  a.rows[4].properties.programRef = 'baseline';
  const mandate = row('TradingMandate', 'mandate', { state: 'Authorized', programRef: 'challenger' });
  const programs = [
    row('PlaybookProgram', 'challenger', { baselineProgramRef: 'baseline' }),
    row('PlaybookProgram', 'baseline', { targetUnderlyingRefs: [b.u] }),
  ];
  const client = engine([...a.rows, ...b.rows, ...programs, mandate]);
  assert.deepEqual((await client.run(['--apply'])).protectedSkipped, counts(2));
  assert.deepEqual(client.calls, []);
  for (const ref of [{ lastTelemetryRef: 'last' }, {}]) {
    const telemetry = engine([...b.rows,
      row('TradingMandate', 'mandate', { state: 'Suspended', ...ref }),
      row('ExecutionTelemetry', 'last', { marketRef: b.m, mandateRef: ref.lastTelemetryRef ? 'other' : 'mandate' })]);
    assert.deepEqual((await telemetry.run(['--apply'])).protectedSkipped, counts(1));
    assert.deepEqual(telemetry.calls, []);
  }
});

test('protection crosses legs, reverse program matches and their other events to a fixed point', async () => {
  const a = event(), b = event('poly', 'other'), independent = event('nba', 'separate');
  for (const e of [a, b]) e.rows[4].properties.programRef = 'shared';
  const client = engine([...a.rows, ...b.rows, ...independent.rows, row('PlaybookProgram', 'shared'),
    row('Position', 'open', { side: 'long', quantity: '1', marketRef: a.m })]);
  const plan = await client.run(['--apply']);
  assert.deepEqual(plan.protectedSkipped, counts(2));
  assert.deepEqual(plan.deletedCounts, counts(1));
  assert.deepEqual(plan.candidates.Market, [independent.m]);
});

test('restricted or unknown markings abort before requesting report contents', async () => {
  const a = event();
  for (const markings of [['SEALED_HOLDOUT'], ['FOLD_VALIDATION'], ['UNKNOWN'], null]) {
    const client = engine([...a.rows, row('EvaluationReport', 'report', { markings })]);
    await assert.rejects(client.run(['--apply']), /EvaluationReport/);
    assert.deepEqual(client.calls, []);
    const queries = client.queries.filter(q => q.type === 'EvaluationReport');
    assert.ok(queries.every(q => !q.select.includes('predictionMetricsJson')));
  }
});

test('compartment-only restrictions or incomplete classifications stop all detail reads, even on a later page', async () => {
  const a = event();
  for (const dataClassification of [
    ...['SEALED_HOLDOUT', 'FOLD_VALIDATION', 'UNKNOWN'].map(mark => ({ sensitivity: 'INTERNAL', compartments: [mark] })),
    ...['RESTRICTED', 'CONFIDENTIAL', 'UNKNOWN'].map(sensitivity => ({ sensitivity, compartments: [] })),
    null, {}, { compartments: [] }, { sensitivity: 'INTERNAL' }, { sensitivity: 'PUBLIC', compartments: '' },
    { sensitivity: 'INTERNAL', compartments: [], unknownLabel: true },
  ]) {
    const client = engine([...a.rows, row('EvaluationReport', 'safe'),
      row('EvaluationReport', 'restricted', { markings: [], dataClassification })], { pageSize: 1 });
    await assert.rejects(client.run(['--apply']), /EvaluationReport/);
    assert.deepEqual(client.calls, []);
    assert.ok(client.queries.every(q => !q.select.includes('predictionMetricsJson')));
  }
});

test('the detail filter excludes reports reclassified after the summary scan', async () => {
  for (const change of [
    { markings: ['SEALED_HOLDOUT'] }, { markings: ['FOLD_VALIDATION'] },
    { dataClassification: { sensitivity: 'PUBLIC', compartments: ['SEALED_HOLDOUT'] } },
    { dataClassification: { sensitivity: 'INTERNAL', compartments: ['FOLD_VALIDATION'] } },
    { dataClassification: { sensitivity: 'RESTRICTED', compartments: [] } },
    { dataClassification: { sensitivity: 'INTERNAL' } },
  ]) {
    const report = row('EvaluationReport', 'report');
    const client = engine([...event().rows, report], {
      queryOverride: q => {
        if (q.select.includes('predictionMetricsJson')) Object.assign(report.properties, change);
      },
    });
    await assert.rejects(client.run(['--apply']), /Incomplete EvaluationReport inventory/);
    assert.deepEqual(client.calls, []);
  }
});

test('omitted or invalid report dependency details abort the entire plan, including between stages', async () => {
  const a = event();
  for (const result of [{ items: [] }, { items: [row('EvaluationReport', 'report')] },
    ...[{ predictionMetricsJson: '{bad json' }, { studyRef: null }, { reportId: 'other' }].map(patch => ({
      items: [row('EvaluationReport', patch.reportId ?? 'report', { programRef: null, modelArtifactResourceId: null,
        restatesReportId: null, predictionMetricsJson: null, ...patch })],
    }))]) {
    const client = engine([...a.rows, row('EvaluationReport', 'report')], {
      queryOverride: q => q.select.includes('predictionMetricsJson') ? Response.json(result) : null,
    });
    await assert.rejects(client.run(['--apply']), /EvaluationReport/);
    assert.deepEqual(client.calls, []);
  }
  const client = engine(a.rows, {
    onApplied: objects => objects.set('report', row('EvaluationReport', 'report', { markings: ['FOLD_VALIDATION'] })),
  });
  await assert.rejects(client.run(['--apply']), /EvaluationReport/);
  assert.deepEqual(client.calls, ['OpportunityLegSource', 'index_status tx-OpportunityLegSource']);
});

test('a halt, stale schedule or disconnected observation cannot establish settlement', async () => {
  const a = event();
  a.rows[1].properties.status = 'trading';
  for (const rows of [a.rows, [a.rows[4]], [row('Underlying', a.u, {
    kind: 'world_event', assetClass: 'prediction_market', expectedResolutionAt: old,
  })]]) {
    const client = engine(rows);
    assert.deepEqual((await client.run(['--apply'])).eligibleCounts, counts(0));
    assert.deepEqual(client.calls, []);
  }
  a.rows[0].properties.expectedResolutionAt = old;
  assert.deepEqual((await engine(a.rows).run()).eligibleCounts, counts(0));
  a.rows[1].properties.predictionSpec = { closesAt: old, resolutionState: 'open' };
  assert.deepEqual((await engine(a.rows).run()).eligibleCounts, counts(0));
  a.rows[1].properties.predictionSpec.resolutionState = 'resolved';
  assert.deepEqual((await engine(a.rows).run()).eligibleCounts, counts(1));
});

test('a nonterminal checkpoint vetoes even stale, apparently settled predictions', async () => {
  const a = event();
  a.rows[0].properties.expectedResolutionAt = old;
  for (const lifecycleStage of ['in_progress_active', 'pre_event', 'quiescent_intermission', 'late_freeze', 'unknown']) {
    a.rows[0].properties.eventCheckpoint = { lifecycleStage, observedAt: old, windowRegime: 'quiescent_safe' };
    const client = engine(a.rows);
    assert.deepEqual((await client.run(['--apply'])).eligibleCounts, counts(0));
    assert.deepEqual(client.calls, []);
  }
  a.rows[0].properties.eventCheckpoint = { lifecycleStage: 'settled', observedAt: old, windowRegime: 'frozen' };
  assert.deepEqual((await engine(a.rows).run()).eligibleCounts, counts(1));
  a.rows[0].properties.eventCheckpoint.windowRegime = 'live_latency_exposed';
  assert.deepEqual((await engine(a.rows).run()).eligibleCounts, counts(0));
  a.rows[0].properties.eventCheckpoint.windowRegime = 'frozen';
  a.rows[0].properties.eventCheckpoint.observedAt = atCutoff;
  assert.deepEqual((await engine(a.rows).run()).eligibleCounts, counts(0));
});

test('a missing checkpoint projection cannot be mistaken for an absent checkpoint', async () => {
  const a = event();
  const client = engine(a.rows, {
    queryOverride: q => q.type === 'Underlying' ? Response.json({ items: [a.rows[0]] }) : null,
  });
  await assert.rejects(client.run(['--apply']), /Incomplete Underlying inventory projection/);
  assert.deepEqual(client.calls, []);
});

test('pruner parse errors never print option values', () => {
  for (const arg of ['--token=private-value', '--key=private-value', 'private-value']) {
    const result = spawnSync(process.execPath, ['scripts/prune-settled-prediction-objects.mjs', arg], { encoding: 'utf8' });
    assert.equal(result.status, 1);
    assert.doesNotMatch(result.stderr + result.stdout, /private-value/);
    if (arg.startsWith('--')) assert.ok(result.stderr.includes(arg.split('=')[0]));
  }
});
