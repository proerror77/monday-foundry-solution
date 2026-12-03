import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { KEYS, register, safety } from '../src/implementation.mjs';
import { document } from '../src/ontology.mjs';
import { trading } from '../src/trading.mjs';
import { missingIn, print, problemsIn, readTables, TABLES } from '../scripts/trading.mjs';

const model = new Ontology(document);
const { handlers, sources } = register();
const names = trading.objectTypes.map(type => type.apiName);
const schemaOf = (type, name) => model.object(type).properties[name]?.schema;

// An invented system: one exchange, one account, two strategies run by one host.
const at = '2026-01-02T00:00:00Z', ago = seconds => new Date(Date.parse(at) - seconds * 1000).toISOString();
const tables = (over = {}) => ({
  TradingSystem: [{ id: 'example', title: 'Example' }],
  AssetClass: [{ id: 'crypto', title: 'Crypto', systemId: 'example' }],
  Venue: [{ id: 'bybit', title: 'Bybit', kind: 'exchange', assetClassIds: ['crypto'] }],
  Instrument: ['btc', 'eth'].map(coin => ({ id: `bybit-${coin}usdt-perpetual`, title: `${coin.toUpperCase()}USDT`, venueId: 'bybit', assetClassId: 'crypto', symbol: `${coin.toUpperCase()}USDT`, product: 'perpetual', underlying: coin.toUpperCase(), quote: 'USDT' })),
  TradingAccount: [{ id: 'bybit-one', title: 'One', venueId: 'bybit', kind: 'account', environment: 'real', equityUsd: 1000, readAt: ago(5) }],
  Strategy: [{ id: 'breakout', title: 'Breakout', summary: 'follows breakouts' }, { id: 'carry', title: 'Carry', summary: 'collects funding' }],
  Host: [{ id: 'host-a', title: 'Host A', location: 'somewhere', state: 'running', lastBeatAt: ago(2) }],
  StrategyRun: ['breakout', 'carry'].map(id => ({ id: `${id}-on-one`, title: id, strategyId: id, hostId: 'host-a', accountId: 'bybit-one', mode: 'live', state: 'running', lastBeatAt: ago(3) })),
  Position: [
    { id: 'bybit-one.bybit-btcusdt-perpetual.long', title: 'BTC long', accountId: 'bybit-one', instrumentId: 'bybit-btcusdt-perpetual', runId: 'breakout-on-one', side: 'long', quantity: 0.01, notionalUsd: 800 },
    { id: 'bybit-one.bybit-ethusdt-perpetual.short', title: 'ETH short', accountId: 'bybit-one', instrumentId: 'bybit-ethusdt-perpetual', runId: 'carry-on-one', side: 'short', quantity: 0.1, notionalUsd: 300 },
  ],
  ...over,
});
const read = (over = {}, t = tables()) => TABLES.map(id => ({ id, title: id, systemId: 'example', claimedAt: ago(5), rows: t[id].length, readAt: ago(5), ...over[id] }));
const look = ({ TableReading, ...over } = {}, when = at) => { const t = tables(over); return safety({ ...t, TableReading: TableReading ?? read({}, t) }, when); };
const change = (type, index, fields) => ({ [type]: tables()[type].map((row, i) => i === index ? { ...row, ...fields } : row) });
const kinds = report => report.reasons.map(reason => reason.kind);
const why = report => report.reasons.map(({ kind, subjects }) => [kind, ...subjects.map(subject => subject.id)]);

test('the relations of the trading system are the ones it was drawn with', () => {
  assert.deepEqual(trading.linkTypes.map(l => [l.from.type, l.from.name, l.from.cardinality, l.to.type, l.to.name, l.to.cardinality].join(' ')).sort(), [
    'AssetClass system one TradingSystem assetClasses many',
    'Instrument assetClass one AssetClass instruments many',
    'Instrument venue one Venue instruments many',
    'Position account one TradingAccount positions many',
    'Position instrument one Instrument positions many',
    'Position run one StrategyRun positions many',
    'StrategyRun account one TradingAccount runs many',
    'StrategyRun host one Host runs many',
    'StrategyRun strategy one Strategy runs many',
    'TableReading system one TradingSystem readings many',
    'TradingAccount venue one Venue accounts many',
    'Venue assetClasses many AssetClass venues many',
  ]);
});

test('every relation is a key: one row naming another', () => {
  assert.deepEqual(KEYS.map(k => k.link).sort(), trading.linkTypes.map(l => l.apiName).sort());
  for (const { link, type, name, key, to } of KEYS) {
    const l = model.links.get(link), schema = schemaOf(type, key);
    assert.deepEqual([l.from.type, l.from.name, l.to.type], [type, name, to], link);
    assert.ok(schema, `${type} has no ${key}`);
    assert.equal(l.from.cardinality, schema.type === 'array' ? 'many' : 'one', `${link}: one value is one relation, a list is many`);
    assert.deepEqual(schema.type === 'array' ? schema.items : schema, schemaOf(to, 'id'), `${link}: a key is spelled like the id it names`);
  }
  const keyed = new Set(KEYS.map(k => `${k.type}.${k.key}`));
  for (const type of names) for (const property of Object.keys(model.object(type).properties))
    if (/Ids?$/.test(property)) assert.ok(keyed.has(`${type}.${property}`), `${type}.${property} names something, but nothing relates it`);
});

test('every object mirrors a row of one table, column by column', () => {
  assert.deepEqual(model.document.dataSources.map(s => s.objectType).sort(), names.filter(name => name !== 'TableReading').sort());
  for (const source of model.document.dataSources) {
    assert.deepEqual(source.properties, Object.fromEntries(Object.keys(model.object(source.objectType).properties).map(name => [name, name])), source.apiName);
    assert.ok(sources.has(source.apiName), source.apiName);
  }
});

test('facts come through tables, so no action carries them', () => {
  assert.deepEqual(trading.actionTypes.map(a => [a.apiName, Object.keys(a.parameters.properties)]), [['OpenLoad', ['systemId', 'tables', 'readAt']], ['CloseLoad', ['systemId', 'tables', 'readAt']]]);
  for (const { parameters } of trading.actionTypes) assert.deepEqual(parameters.properties.tables.properties, Object.fromEntries(TABLES.map(type => [type, { type: 'integer', minimum: 0 }])), 'how many rows a table has, and nothing of what is in it');
});

test('a load must be later than the one on record, table by table, and not from the future', async () => {
  const on = readings => ({ readBatch: async refs => refs.map(r => readings[r.id] && { ref: r, revision: 1, properties: { id: r.id, claimedAt: readings[r.id], readAt: '2020-01-01T00:00:00Z' } }).filter(Boolean) });
  const claimed = { TradingAccount: 1, Position: 2 };
  const later = (readAt, readings = {}) => handlers.get('LoadIsLater')({ tables: claimed, readAt }, { objects: on(readings) });
  assert.equal(await later('2026-01-02T00:00:00Z'), true, 'the first load');
  assert.equal(await later('2026-01-02T00:00:01Z', { Position: '2026-01-02T00:00:00Z' }), true);
  assert.equal(await later('2026-01-02T00:00:00Z', { Position: '2026-01-02T00:00:00Z' }), true, 'the same load, finished after an interruption');
  assert.equal(await later('2026-01-02T00:00:00Z', { Position: '2026-01-01T23:45:00-00:30' }), false, 'instants are compared, not their spelling');
  assert.equal(await later('2026-01-01T23:59:59Z', { Position: '2026-01-02T00:00:00Z' }), false, 'a delayed load');
  assert.equal(await later('2026-01-02T00:00:00Z', { Host: '2027-01-01T00:00:00Z' }), true, 'another table');
  assert.equal(await later(new Date(Date.now() + 3_600_000).toISOString()), false, 'a load from the future would shut out every later one');

  const open = (readAt, readings) => handlers.get('LoadIsOpen')({ tables: claimed, readAt }, { objects: on(readings) });
  const both = at => ({ TradingAccount: at, Position: at });
  assert.equal(await open('2026-01-02T00:00:00Z', both('2026-01-02T00:00:00Z')), true);
  assert.equal(await open('2026-01-02T00:00:00Z', both('2026-01-02T00:30:00+00:30')), true, 'the same instant, spelled otherwise');
  assert.equal(await open('2026-01-02T00:00:00Z', { ...both('2026-01-02T00:00:00Z'), Position: '2026-01-02T00:00:01Z' }), false, 'a later load has claimed one of them since');
  assert.equal(await open('2026-01-02T00:00:00Z', { TradingAccount: '2026-01-02T00:00:00Z' }), false, 'it was never claimed');
});

test('tables are loaded in an order in which a row is never ahead of what it names', () => {
  assert.deepEqual([...TABLES].sort(), names.filter(name => name !== 'TableReading').sort());
  for (const { type, to } of KEYS) if (TABLES.includes(type)) assert.ok(TABLES.indexOf(to) < TABLES.indexOf(type), `${type} names ${to}`);
});

test('a host names no address, and an account no key', () => {
  for (const type of names) for (const property of Object.keys(model.object(type).properties))
    assert.doesNotMatch(property, /\bip\b|address|secret|password|token|apiKey|credential/i, `${type}.${property}`);
});

test('every object type is in one group, so each scene can be opened by itself', () => {
  assert.deepEqual(model.document.typeGroups.map(g => g.apiName), ['Trading', 'Research']);
  for (const type of model.document.objectTypes) assert.deepEqual(type.groups, [names.includes(type.apiName) ? 'Trading' : 'Research'], type.apiName);
});

// A stand-in for the engine's edit surface.
const graphOf = rows => {
  const links = new Set(), all = Object.entries(rows).flatMap(([type, list]) => list.map(properties => ({ ref: { type, id: properties.id }, revision: 1, properties })));
  const edge = ({ type, from, to }) => JSON.stringify([type, from.id, to.id]);
  return {
    links, writes: 0, edits: [],
    readBatch: async refs => refs.map(r => all.find(o => o.ref.type === r.type && o.ref.id === r.id)).filter(Boolean),
    async edit(ref, revision, fields) { this.edits.push([ref.id, fields]); Object.assign(all.find(o => o.ref.type === ref.type && o.ref.id === ref.id).properties, fields); },
    query: async ({ type, limit, cursor }) => { const list = all.filter(o => o.ref.type === type), start = Number(cursor ?? 0), end = start + Math.min(limit, 1); return { items: list.slice(start, end), cursor: end < list.length ? String(end) : undefined }; },
    follow: async (ref, name) => { const { link, to } = KEYS.find(k => k.type === ref.type && k.name === name); return [...links].map(l => JSON.parse(l)).filter(([l, from]) => l === link && from === ref.id).map(([, , id]) => ({ ref: { type: to, id } })); },
    async linkBatch(edges) { for (const e of edges) { links.add(edge(e)); this.writes += 1; } },
    async unlink(e) { links.delete(edge(e)); this.writes += 1; },
  };
};
const closing = { systemId: 'example', tables: { TradingAccount: 1, Position: 2 }, readAt: at };
const relate = graph => handlers.get('CloseLoad')(closing, { objects: graph, edit: async (ref, body) => { await body(graph); return ref; } });
const related = graph => [...graph.links].map(l => JSON.parse(l).join(' ')).sort();

test('relations follow the keys: added, moved and taken away', async () => {
  const graph = graphOf(tables());
  assert.deepEqual(await relate(graph), { type: 'TableReading', id: 'TradingAccount' });
  assert.deepEqual(related(graph).filter(l => /Position|Runs/.test(l)), [
    'AccountPositions bybit-one.bybit-btcusdt-perpetual.long bybit-one',
    'AccountPositions bybit-one.bybit-ethusdt-perpetual.short bybit-one',
    'AccountRuns breakout-on-one bybit-one',
    'AccountRuns carry-on-one bybit-one',
    'HostRuns breakout-on-one host-a',
    'HostRuns carry-on-one host-a',
    'InstrumentPositions bybit-one.bybit-btcusdt-perpetual.long bybit-btcusdt-perpetual',
    'InstrumentPositions bybit-one.bybit-ethusdt-perpetual.short bybit-ethusdt-perpetual',
    'RunPositions bybit-one.bybit-btcusdt-perpetual.long breakout-on-one',
    'RunPositions bybit-one.bybit-ethusdt-perpetual.short carry-on-one',
    'StrategyRuns breakout-on-one breakout',
    'StrategyRuns carry-on-one carry',
  ]);
  assert.equal(graph.links.size, 19);
  graph.writes = 0;
  await relate(graph);
  assert.equal(graph.writes, 0, 'nothing changed, so nothing is written');

  const moved = graphOf(tables(change('Position', 0, { runId: 'carry-on-one' })));
  for (const link of graph.links) moved.links.add(link);
  await relate(moved);
  assert.ok(related(moved).includes('RunPositions bybit-one.bybit-btcusdt-perpetual.long carry-on-one'));
  assert.equal(moved.links.size, 19, 'the old relation went away');

  const loose = graphOf(tables(change('Position', 0, { runId: undefined })));
  for (const link of graph.links) loose.links.add(link);
  await relate(loose);
  assert.equal(loose.links.size, 18, 'no key, no relation');
});

test('a table counts as read when its load is closed, not when it is claimed', async () => {
  const graph = graphOf({ ...tables(), TableReading: read({ TradingAccount: { claimedAt: at }, Position: { claimedAt: at } }) });
  await relate(graph);
  assert.deepEqual(graph.edits, [['TradingAccount', { readAt: at }], ['Position', { readAt: at }]]);
  await relate(graph);
  assert.equal(graph.edits.length, 2, 'closing it again changes nothing');
  const unfinished = look({ TableReading: read({ Position: { claimedAt: at, readAt: ago(31) } }) });
  assert.deepEqual([unfinished.verdict, why(unfinished)], ['unsafe', [['oldTable', 'Position']]], 'a load that was never finished is not a reading');
  assert.deepEqual(why(look({ TableReading: read({ Position: { claimedAt: at, readAt: undefined } }) })), [['oldTable', 'Position']]);
});

test('a load is closed only when as much is on record as it had', async () => {
  const whole = (claimed, over) => handlers.get('LoadIsWhole')({ tables: claimed }, { objects: graphOf(tables(over)) });
  assert.equal(await whole({ TradingAccount: 1, Position: 2 }), true);
  assert.equal(await whole({ TradingAccount: 1, Position: 1 }), false, 'a row of an earlier load is still there');
  assert.equal(await whole({ TradingAccount: 2, Position: 2 }), false, 'a row is missing');
  assert.equal(await whole({ Position: 0 }, { Position: [] }), true, 'an empty table is a table too');
});

test('a claim says how many rows are coming', async () => {
  const graph = { ...graphOf({ TableReading: read({ TradingAccount: { claimedAt: at, rows: 1 } }).filter(r => r.id !== 'Position') }), created: [], async create(ref, fields) { this.created.push([ref.id, fields]); } };
  await handlers.get('OpenLoad')(closing, { edit: async (ref, body) => body(graph) });
  assert.deepEqual([graph.created, graph.edits], [[['Position', { id: 'Position', title: 'Position', systemId: 'example', claimedAt: at, rows: 2 }]], []], 'what it said already is not said again');
  await handlers.get('OpenLoad')({ ...closing, tables: { TradingAccount: 3 } }, { edit: async (ref, body) => body(graph) });
  assert.deepEqual(graph.edits, [['TradingAccount', { systemId: 'example', claimedAt: at, rows: 3 }]]);
});

test('a table that is not what its last load left is not called safe', () => {
  const changed = TableReading => { const report = look({ TableReading }); return [report.verdict, why(report)]; };
  assert.deepEqual(changed(read({ Position: { rows: 1 } })), ['unsafe', [['changed', 'Position']]], 'a delayed load brought one back');
  assert.deepEqual(changed(read({ Strategy: { rows: 3 } })), ['unsafe', [['changed', 'Strategy']]]);
  assert.deepEqual(changed(read({ Position: { rows: 1, claimedAt: at } })), ['safe', []], 'a load is on its way, so nothing is settled yet');
  const t = tables(), now = read({ Position: { rows: 1 } });
  const during = before => { const report = safety({ ...t, TableReading: now }, at, before); return [report.verdict, why(report)]; };
  const moving = ['watch', [['moving', 'Position']]];
  assert.deepEqual(during(read({ Position: { claimedAt: ago(9), readAt: ago(9) } })), moving, 'it was loaded while this was being read');
  assert.deepEqual(during(read({ Position: { readAt: ago(9) } })), moving, 'it was closed while this was being read');
  assert.deepEqual(during(read({ Position: { claimedAt: ago(9) } })), moving, 'it was claimed while this was being read');
  assert.deepEqual(during(now.filter(r => r.id !== 'Position')), moving, 'it was read for the first time while this was being read');
});

test('what was read while a load opened or closed is read again, and a system that never stands still is not called safe', async () => {
  const t = tables(), graph = graphOf({ ...t, TableReading: [] });
  const report = async readings => {
    let turn = 0;
    const objects = { query: async call => call.type !== 'TableReading' ? graph.query(call)
      : { items: readings[Math.min(turn++, readings.length - 1)].map(properties => ({ ref: { type: 'TableReading', id: properties.id }, properties })) } };
    const found = await handlers.get('TradingSafety')({ at }, { objects });
    return [found.verdict, why(found), turn];
  };
  const loaded = (seconds, rows = 2) => read({ Position: { claimedAt: ago(seconds), readAt: ago(seconds), rows } }, t);
  assert.deepEqual(await report([loaded(5)]), ['safe', [], 2]);
  assert.deepEqual(await report([loaded(5), loaded(4)]), ['safe', [], 4], 'the second time nothing moved');
  assert.deepEqual(await report([loaded(5), loaded(4, 3)]), ['unsafe', [['changed', 'Position']], 4], 'and the third position is still missing');
  assert.deepEqual(await report([read({ Position: { claimedAt: at } }, t)]), ['safe', [], 2], 'a load that is on its way all along');
  assert.deepEqual(await report([9, 8, 7, 6, 5, 4, 3].map(seconds => loaded(seconds))), ['watch', [['moving', 'Position']], 6]);
});

test('an account whose equity nobody read is not worth nothing', () => {
  const t = tables(), unread = look(change('TradingAccount', 0, { equityUsd: undefined }));
  assert.deepEqual([unread.equityUsd, unread.verdict, why(unread)], [null, 'watch', [['noEquity', 'bybit-one']]]);
  assert.match(print(unread), /^权益 +不知道$/m);
  const partly = look({ TradingAccount: [...t.TradingAccount, { ...t.TradingAccount[0], id: 'bybit-two', equityUsd: undefined }] });
  assert.deepEqual([partly.equityUsd, why(partly)], [1000, [['noEquity', 'bybit-two']]]);
  assert.match(print(partly), /^权益 +已知的 \$1,000$/m);
  assert.match(print(look()), /^权益 +\$1,000$/m);
  const empty = look(change('TradingAccount', 0, { equityUsd: 0 }));
  assert.deepEqual([empty.equityUsd, empty.verdict], [0, 'safe'], 'an account that was read, and is empty');
  const none = look({ TradingAccount: [], StrategyRun: [], Position: [] });
  assert.deepEqual([none.equityUsd, none.atLeast], [null, true], 'with no account on record nothing adds up to zero');
  assert.match(print(none), /^总和 +至少 /m);
  assert.deepEqual(kinds(look({ TradingAccount: [...t.TradingAccount, { ...t.TradingAccount[0], id: 'bybit-test', environment: 'test', equityUsd: undefined }] })), [], 'test money is nobody\'s equity');
});

test('a run that was stopped says nothing about now', () => {
  const stopped = { Position: [], StrategyRun: tables().StrategyRun.map(row => ({ ...row, state: 'stopped' })) };
  const bare = look(stopped);
  assert.deepEqual([bare.verdict, why(bare)], ['watch', [['noRun', 'host-a']]], 'its host is on, and nobody knows what it runs now');
  assert.deepEqual(why(look({ ...stopped, ...change('Host', 0, { state: 'unknown', lastBeatAt: undefined }) })), [['noRun', 'host-a']], 'nothing hangs on that host');
  assert.deepEqual(why(look({ ...stopped, Host: [] })), [], 'a machine may go once nothing runs on it');
  assert.deepEqual(why(look({ Host: [], Position: [] })).map(([kind]) => kind), ['idle', 'dangling'], 'but not while something does');
});

test('a run that was stopped leaves the relations, and what it still holds keeps pointing at it', async () => {
  const before = graphOf(tables());
  await relate(before);
  const graph = graphOf(tables(change('StrategyRun', 0, { state: 'stopped' })));
  for (const link of before.links) graph.links.add(link);
  await relate(graph);
  assert.deepEqual(related(graph).filter(l => l.includes('breakout-on-one')), ['RunPositions bybit-one.bybit-btcusdt-perpetual.long breakout-on-one']);
});

test('a key that names nothing on record relates nothing', async () => {
  const graph = graphOf(tables({ Host: [] }));
  await relate(graph);
  assert.deepEqual(related(graph).filter(l => l.startsWith('HostRuns')), []);
});

test('a list of keys is many relations', async () => {
  const graph = graphOf(tables({ AssetClass: ['crypto', 'equity'].map(id => ({ id, title: id, systemId: 'example' })), ...change('Venue', 0, { assetClassIds: ['crypto', 'equity'] }) }));
  await relate(graph);
  assert.deepEqual(related(graph).filter(l => l.startsWith('AssetClassVenues')), ['AssetClassVenues bybit crypto', 'AssetClassVenues bybit equity']);
});

test('the total: long, short, gross and net, and the same by exchange and by coin', () => {
  const report = look();
  assert.deepEqual(report.total, { long: 800, short: 300, gross: 1100, net: 500, positions: 2 });
  assert.deepEqual(report.venues, [{ id: 'bybit', title: 'Bybit', long: 800, short: 300, gross: 1100, net: 500, positions: 2 }]);
  assert.deepEqual(report.coins.map(c => [c.id, c.net]), [['BTC', 800], ['ETH', -300]]);
  assert.equal(report.equityUsd, 1000);
  assert.deepEqual(report.runs.map(r => [r.id, r.status, r.silentSeconds, r.positions, r.gross]), [['breakout-on-one', 'running', 3, 1, 800], ['carry-on-one', 'running', 3, 1, 300]]);
  assert.deepEqual([report.verdict, report.reasons], ['safe', []]);
});

test('each exchange adds up only its own accounts', () => {
  const t = tables(), report = look({
    Venue: [...t.Venue, { id: 'binance', title: 'Binance', kind: 'exchange', assetClassIds: ['crypto'] }],
    TradingAccount: [...t.TradingAccount, { ...t.TradingAccount[0], id: 'binance-one', venueId: 'binance', equityUsd: 500 }],
    StrategyRun: [...t.StrategyRun, { ...t.StrategyRun[0], id: 'breakout-on-binance', accountId: 'binance-one' }],
    Position: [...t.Position, { ...t.Position[0], id: 'binance-one.bybit-btcusdt-perpetual.long', accountId: 'binance-one', runId: 'breakout-on-binance', notionalUsd: 50 }],
  });
  assert.deepEqual(report.venues.map(v => [v.id, v.gross, v.positions]), [['binance', 50, 1], ['bybit', 1100, 2]]);
  assert.deepEqual([report.total.gross, report.equityUsd, report.verdict], [1150, 1500, 'safe']);
});

test('test money is never added to real money', () => {
  const t = tables(), report = look({
    TradingAccount: [...t.TradingAccount, { id: 'bybit-test', title: 'T', venueId: 'bybit', kind: 'account', environment: 'test', equityUsd: 9999 }],
    Position: [...t.Position, { id: 'x', title: 'x', accountId: 'bybit-test', instrumentId: 'bybit-btcusdt-perpetual', side: 'long', quantity: 1, notionalUsd: 5000 }],
  });
  assert.deepEqual([report.total.gross, report.equityUsd, report.test.gross, report.verdict], [1100, 1000, 5000, 'safe']);
});

test('a position nobody is watching is unsafe', () => {
  for (const [name, over, status] of [
    ['the run has gone silent', change('StrategyRun', 0, { lastBeatAt: ago(61) }), 'silent'],
    ['the run never reported', change('StrategyRun', 0, { lastBeatAt: undefined }), 'silent'],
    ['the run stopped', change('StrategyRun', 0, { state: 'stopped' }), 'stopped'],
    ['its host stopped', change('Host', 0, { state: 'stopped' }), 'hostDown'],
    ['its host has gone silent', change('Host', 0, { lastBeatAt: ago(61) }), 'hostDown'],
  ]) {
    const report = look(over);
    assert.equal(report.verdict, 'unsafe', name);
    assert.deepEqual(report.reasons.find(r => r.kind === 'unattended').subjects[0], { id: 'bybit-one.bybit-btcusdt-perpetual.long', title: 'BTC long' }, name);
    assert.equal(report.runs[0].status, status, name);
    assert.ok(!kinds(report).includes('idle'), 'it holds something, so it is worse than idle');
  }
  const ended = look({ Position: [], ...change('StrategyRun', 0, { state: 'stopped', lastBeatAt: undefined }) });
  assert.equal(ended.runs[0].status, 'stopped', 'stopping it is why it is silent');
  assert.equal(look(change('StrategyRun', 0, { state: 'paused' })).verdict, 'safe', 'a paused run still watches what it holds');
  assert.equal(look(change('Host', 0, { lastBeatAt: undefined })).verdict, 'safe', 'a host that reports no heartbeat is judged by its state');
});

test('a position no run claims is unsafe, and so is one in the wrong place', () => {
  assert.deepEqual(kinds(look(change('Position', 0, { runId: undefined }))), ['unexplained']);
  assert.deepEqual(kinds(look(change('StrategyRun', 0, { mode: 'paper' }))), ['misplaced'], 'a run that may only simulate holds real money');
  const t = tables(), second = { ...t.TradingAccount[0], id: 'bybit-two', title: 'Two' };
  assert.deepEqual(kinds(look({ TradingAccount: [...t.TradingAccount, second], ...change('Position', 0, { accountId: 'bybit-two' }) })), ['misplaced'], 'a run holds a position in an account it does not use');
});

test('an account that cannot be read is unsafe, because the total is then only a minimum', () => {
  for (const over of [{ readAt: ago(31) }, { readAt: undefined }]) {
    const report = look(change('TradingAccount', 0, over));
    assert.deepEqual([report.verdict, kinds(report), report.atLeast], ['unsafe', ['unread'], true]);
    assert.equal(report.total.gross, 1100, 'what was last read still counts');
  }
  assert.equal(look().atLeast, false);
});

test('nothing is alive or read in the future: a wrong clock is not a heartbeat', () => {
  assert.deepEqual(kinds(look(change('StrategyRun', 0, { lastBeatAt: ago(-3600) }))), ['unattended']);
  assert.deepEqual(kinds(look(change('Host', 0, { lastBeatAt: ago(-3600) }))), ['unattended']);
  assert.deepEqual(kinds(look(change('TradingAccount', 0, { readAt: ago(-3600) }))), ['unread']);
  assert.equal(look(change('StrategyRun', 0, { lastBeatAt: ago(-5) })).verdict, 'safe', 'clocks differ by a few seconds');
});

test('what deserves a look but holds nothing', () => {
  const bare = { Position: [] };
  assert.deepEqual([look(bare).verdict, look(bare).total.gross], ['safe', 0]);
  const silent = look({ ...bare, ...change('StrategyRun', 0, { lastBeatAt: ago(300) }) });
  assert.deepEqual([silent.verdict, kinds(silent)], ['watch', ['idle']]);
  const late = look(change('StrategyRun', 0, { lastBeatAt: ago(16) }));
  assert.deepEqual([late.verdict, kinds(late), late.runs[0].status], ['watch', ['late'], 'late']);
  assert.deepEqual(kinds(look({ ...bare, ...change('StrategyRun', 0, { state: 'stopped' }) })), [], 'a run that was stopped and holds nothing is finished');
});

test('what is not on record is never called safe', () => {
  const nothing = look({ TradingAccount: [], StrategyRun: [], Position: [] });
  assert.deepEqual([nothing.verdict, why(nothing)], ['unknown', [['noAccount', 'bybit'], ['noRun', 'host-a']]]);
  assert.deepEqual(nothing.reasons[1].subjects, [{ id: 'host-a', title: 'Host A' }], 'named the way a person would');
  const t = tables(), onlyTest = look({ TradingAccount: [{ ...t.TradingAccount[0], environment: 'test' }], StrategyRun: [], Position: [] });
  assert.deepEqual([onlyTest.verdict, kinds(onlyTest)], ['unknown', ['noAccount', 'noRun']], 'test money says nothing about real money');
  const another = look({ Venue: [...t.Venue, { id: 'binance', title: 'Binance', kind: 'exchange', assetClassIds: ['crypto'] }] });
  assert.deepEqual([another.verdict, why(another)], ['watch', [['noAccount', 'binance']]], 'one exchange is known, another is not yet');
  const bare = look({ Host: [...t.Host, { id: 'host-b', title: 'B', location: 'x', state: 'running' }, { id: 'host-c', title: 'C', location: 'x', state: 'stopped' }] });
  assert.deepEqual([bare.verdict, why(bare)], ['watch', [['noRun', 'host-b']]], 'a machine that is on, and nobody knows what it runs');
  const strange = look({ TradingAccount: [], StrategyRun: [], Position: [t.Position[0]] });
  assert.equal(strange.verdict, 'unsafe', 'a position is a fact even when nothing around it is on record');
});

test('a fact is kept even when what it names is not on record yet, and that is said', () => {
  const t = tables(), stranger = { ...t.Position[0], id: 'nobody.bybit-btcusdt-perpetual.long', title: 'Whose', accountId: 'nobody', notionalUsd: 70 };
  const report = look({ Position: [...t.Position, stranger] });
  assert.deepEqual([report.verdict, why(report), report.total.gross], ['unsafe', [['unexplained', stranger.id]], 1170], 'it counts, and nobody can say whose it is');
  assert.deepEqual(why(look(change('Position', 0, { runId: 'nobody' }))), [['unexplained', 'bybit-one.bybit-btcusdt-perpetual.long']]);
  const unheard = look(change('Position', 0, { instrumentId: 'bybit-new-perpetual' }));
  assert.deepEqual([unheard.verdict, why(unheard), unheard.coins.map(c => c.id)], ['watch', [['dangling', 'bybit-one.bybit-btcusdt-perpetual.long']], ['unknown', 'ETH']]);
  assert.deepEqual(why(look({ Strategy: [] })), [['dangling', 'breakout-on-one', 'carry-on-one']]);
  assert.deepEqual(why(look({ ...change('Instrument', 0, { venueId: 'nowhere', assetClassId: 'nothing' }) })), [['dangling', 'bybit-btcusdt-perpetual']], 'named once, however much is missing');
});

test('a host whose state nobody knows is not called safe', () => {
  const unseen = look(change('Host', 0, { state: 'unknown', lastBeatAt: undefined }));
  assert.deepEqual([unseen.verdict, why(unseen)], ['watch', [['unseen', 'host-a']]]);
  assert.equal(look(change('Host', 0, { state: 'unknown' })).verdict, 'safe', 'its own heartbeat is enough');
});

test('a table that has not been read lately makes the whole picture old', () => {
  for (const table of ['TradingAccount', 'Host', 'StrategyRun', 'Position']) {
    for (const TableReading of [read({ [table]: { readAt: ago(31) } }), read().filter(r => r.id !== table)]) {
      const report = look({ TableReading });
      assert.deepEqual([report.verdict, why(report), report.atLeast], ['unsafe', [['oldTable', table]], true], table);
    }
  }
  for (const table of ['Venue', 'Strategy', 'Instrument']) assert.equal(look({ TableReading: read({ [table]: { readAt: ago(90_000) } }) }).verdict, 'safe', `${table} does not change by the second`);
  assert.deepEqual(kinds(look({ TradingAccount: [], StrategyRun: [], Position: [], TableReading: [] })), ['noAccount', 'noRun'], 'with no real account there is nothing to be old');
});

test('a load is whole or not made', () => {
  assert.deepEqual(problemsIn(tables()), []);
  const wrong = over => problemsIn(tables(over)).join('\n');
  assert.match(wrong({ Orders: [] }), /Orders/);
  assert.match(wrong({ Venue: { id: 'bybit' } }), /^Venue is not a list of rows$/m);
  assert.match(wrong({ Venue: null }), /^Venue is not a list of rows$/m);
  assert.match(wrong({ Venue: [null] }), /^Venue without an id/m);
  assert.deepEqual(problemsIn({}), ['there is no table to load']);
  assert.match(wrong({ Strategy: [...tables().Strategy, tables().Strategy[0]] }), /Strategy breakout.*twice/);
  assert.match(wrong(change('Position', 0, { side: 'up' })), /Position bybit-one.bybit-btcusdt-perpetual.long/);
  for (const over of [{ side: 'short' }, { accountId: 'bybit-two' }, { instrumentId: 'bybit-ethusdt-perpetual' }])
    assert.match(wrong(change('Position', 0, over)), /^Position bybit-one\.bybit-btcusdt-perpetual\.long is not called by its account, instrument and side$/m, 'one holding has one name, or it could be counted twice');
  assert.match(wrong(change('Position', 0, { colour: 'red' })), /^Position bybit-one\.bybit-btcusdt-perpetual\.long: .*colour/m);
  assert.match(wrong({ TradingSystem: [{ id: 'example' }] }), /^TradingSystem example, title: .*string/m, 'one line says what is wrong, and where');
  assert.match(wrong(change('TradingAccount', 0, { venueId: undefined })), /TradingAccount bybit-one/);
  assert.match(wrong({ Host: [{ title: 'no id' }] }), /Host/);
});

test('a folder of tables: a file that is no table is said, not passed over', t => {
  const folder = mkdtempSync(`${tmpdir()}/monday-tables-`);
  t.after(() => rmSync(folder, { recursive: true }));
  writeFileSync(`${folder}/Venue.json`, JSON.stringify(tables().Venue));
  writeFileSync(`${folder}/notes.txt`, 'not a table');
  assert.deepEqual(readTables(folder), { Venue: tables().Venue }, 'a table that is not there was not read');
  writeFileSync(`${folder}/Positions.json`, '[]');
  assert.deepEqual(problemsIn(readTables(folder)), ['Positions is not a table of the trading system']);
});

test('a load says what its rows name and nobody has on record', () => {
  const stored = tables(), none = Object.fromEntries(names.map(name => [name, []]));
  assert.deepEqual(missingIn(tables(), none), []);
  assert.deepEqual(missingIn({ Position: tables().Position }, stored), [], 'what the other tables hold is on record');
  assert.deepEqual(missingIn({ Position: tables(change('Position', 0, { accountId: 'nobody' })).Position }, stored), ['Position bybit-one.bybit-btcusdt-perpetual.long names nobody as its accountId']);
  assert.deepEqual(missingIn({ Venue: tables(change('Venue', 0, { assetClassIds: ['crypto', 'nothing'] })).Venue }, stored), ['Venue bybit names nothing as its assetClassIds']);
  assert.equal(missingIn({ TradingAccount: [] }, stored).length, 4, 'two runs and two positions still name the account that went');
  assert.deepEqual(missingIn({ Host: [], StrategyRun: stored.StrategyRun.map(row => ({ ...row, state: 'stopped' })) }, stored), [], 'a run that was stopped relates to nothing');
});
