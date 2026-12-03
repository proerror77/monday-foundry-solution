import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../src/ontology.mjs';
import { daysBetween, register, standingAfter } from '../src/implementation.mjs';
import { verifyVendor } from '../scripts/verify-vendor.mjs';

const model = new Ontology(document);
const { handlers } = register();
const call = (name, input, objects = {}) => handlers.get(name)(input, { objects });

// A stand-in for the engine's read surface: a fixed set of stored objects.
const store = (...records) => {
  const byKey = new Map(records.map(r => [`${r.ref.type}/${r.ref.id}`, r]));
  return {
    readBatch: async refs => refs.map(r => byKey.get(`${r.type}/${r.id}`)).filter(Boolean),
    read: async ref => {
      const found = byKey.get(`${ref.type}/${ref.id}`);
      if (!found) throw new Error('missing ' + ref.id);
      return found;
    },
    follow: async (ref, link) => byKey.get(`${ref.type}/${ref.id}`)?.links?.[link] ?? [],
  };
};
/** One stored month: `exposed` day numbers, and `reserved` day numbers held by one study. */
const month = (id, { exposed = [], reserved = {} } = {}) => ({
  ref: { type: 'MarketMonth', id }, revision: 1,
  properties: { id, exposedDays: exposed, reservedDays: Object.entries(reserved).map(([d, study]) => ({ day: Number(d), study, claim: `claim-of-${study}` })) },
});
const market = { type: 'Market', id: 'binance-usdm' };
const study = { type: 'Study', id: 'study-b' };

test('the vendored engine is the admitted build', () => assert.doesNotThrow(() => verifyVendor()));

test('the engine accepts the definition', () => {
  assert.equal(model.document.id, 'Monday');
  for (const name of ['Market', 'MarketMonth', 'Study', 'Exposure', 'HoldoutClaim', 'Hypothesis', 'Finding', 'CostModel', 'Dataset', 'Evidence'])
    assert.ok(model.objects.has(name), name);
});

test('every function has exactly one implementation', () => {
  const declared = [...model.functions.keys()].sort();
  assert.deepEqual([...handlers.keys()].sort(), declared);
});

test('every object type has a writer, and every link can be created', () => {
  const written = new Set(), linked = new Set();
  for (const action of model.actions.values()) for (const rule of action.rules ?? []) {
    if (rule.op === 'createObject') written.add(rule.object.type);
    if (rule.op === 'addLink') linked.add(rule.link);
  }
  // Written by the function-backed actions, which the e2e suite exercises.
  for (const type of ['MarketMonth', 'Exposure', 'HoldoutClaim', 'CloudAccount', 'Host', 'OpenPort', 'Storage']) written.add(type);
  for (const link of ['MonthMarket', 'ExposureStudy', 'ExposureMonths', 'ClaimStudy', 'ClaimMonths', 'ClaimScoring', 'ClaimContradictions',
    'HostAccount', 'OpenPortAccount', 'OpenPortHosts', 'StorageAccount', 'StorageHosts']) linked.add(link);
  for (const [name, type] of model.objects) if (!type.typeClasses?.some(c => c.kind === 'machinery-log')) assert.ok(written.has(name), `${name} has no writer`);
  for (const name of model.links.keys()) if (!name.endsWith('LogProcess')) assert.ok(linked.has(name), `${name} is never created`);
});

test('the Ontology can neither trade nor change authority', () => {
  const surface = JSON.stringify([...model.actions.keys(), ...model.functions.keys(), ...model.objects.keys()]).toLowerCase();
  for (const word of ['order', 'trade', 'risk', 'resume', 'pause', 'sign', 'dispatch', 'deploy', 'campaign'])
    assert.ok(!surface.includes(word), `the definition must not name "${word}"`);
});

test('organization scope is explicit on every business object', () => {
  for (const type of model.objects.values())
    if (!type.typeClasses?.some(c => c.kind === 'machinery-log')) assert.equal(type.scope, 'organization', type.apiName);
});

test('day ranges are real calendar days, ordered and bounded', () => {
  assert.deepEqual(daysBetween('2026-11-29', '2026-12-01'), ['2026-11-29', '2026-11-30', '2026-12-01']);
  assert.deepEqual(daysBetween('2028-02-28', '2028-03-01'), ['2028-02-28', '2028-02-29', '2028-03-01']);
  for (const [first, last] of [['2026-11-31', '2026-12-01'], ['2026-12-02', '2026-12-01'], ['2026-1-1', '2026-01-02'], ['2025-01-01', '2026-12-31'], ['2026-02-29', '2026-03-01']])
    assert.equal(daysBetween(first, last), undefined, `${first}..${last}`);
});

test('a claim needs every day untouched', async () => {
  const input = { market, firstDay: '2026-11-29', lastDay: '2026-12-02' };
  const untouched = (over, ...records) => call('MarketDaysAreUntouched', { ...input, ...over }, store(...records));
  assert.equal(await untouched({}), true, 'unrecorded months are untouched');
  assert.equal(await untouched({}, month('binance-usdm:2026-11', { exposed: [28] }), month('binance-usdm:2026-12', { exposed: [3] })), true, 'neighbouring days do not matter');
  assert.equal(await untouched({}, month('binance-usdm:2026-12', { exposed: [2] })), false, 'one exposed day is enough');
  assert.equal(await untouched({}, month('binance-usdm:2026-11', { reserved: { 30: 'x' } })), false, 'a reservation blocks a second claim');
  assert.equal(await untouched({}, month('binance-spot:2026-11', { exposed: [29, 30] })), true, 'another market');
  assert.equal(await untouched({ lastDay: '2026-10-01' }), false, 'an invalid range never passes');
});

test('days reserved by one study cannot be exposed by another', async () => {
  const input = { market, firstDay: '2026-12-01', lastDay: '2026-12-02', study };
  const free = record => call('MarketDaysAreFreeFor', input, store(record));
  assert.equal(await free(month('binance-usdm:2026-12', { reserved: { 1: 'study-b' } })), true);
  assert.equal(await free(month('binance-usdm:2026-12', { reserved: { 1: 'study-b', 2: 'study-x' } })), false);
  assert.equal(await free(month('binance-usdm:2026-12', { reserved: { 3: 'study-x' } })), true, 'a day outside the range');
  assert.equal(await free(month('binance-usdm:2026-12', { exposed: [1, 2] })), true, 'exposed days may be looked at again');
});

test('scoring a holdout live needs this study\'s own accepted claim on every day', async () => {
  const input = { market, firstDay: '2026-11-30', lastDay: '2026-12-01', study, role: 'holdout_scored' };
  const nov = month('binance-usdm:2026-11', { reserved: { 30: 'study-b' } }), dec = month('binance-usdm:2026-12', { reserved: { 1: 'study-b' } });
  const claim = { ref: { type: 'HoldoutClaim', id: 'claim-of-study-b' }, revision: 1, properties: { state: 'accepted', firstDay: '2026-11-30', lastDay: '2026-12-01' } };
  assert.equal(await call('HoldoutScoringIsClaimed', input, store(nov, dec, claim)), true);
  assert.equal(await call('HoldoutScoringIsClaimed', input, store(nov, claim)), false, 'one unclaimed day is enough to refuse');
  assert.equal(await call('HoldoutScoringIsClaimed', input, store(nov, month('binance-usdm:2026-12', { reserved: { 1: 'study-x' } }))), false, 'someone else\'s claim');
  assert.equal(await call('HoldoutScoringIsClaimed', input, store(nov, month('binance-usdm:2026-12', { reserved: { 1: 'study-b' }, exposed: [1] }))), false, 'a day already looked at');
  assert.equal(await call('HoldoutScoringIsClaimed', { ...input, role: 'development' }, store()), true, 'other roles need no claim');
});

test('a claim is scored whole, so no day is left reserved behind it', async () => {
  const input = { market, firstDay: '2026-12-01', lastDay: '2026-12-02', study, role: 'holdout_scored' };
  const claim = lastDay => ({ ref: { type: 'HoldoutClaim', id: 'claim-of-study-b' }, revision: 1, properties: { state: 'accepted', firstDay: '2026-12-01', lastDay } });
  const held = month('binance-usdm:2026-12', { reserved: { 1: 'study-b', 2: 'study-b', 3: 'study-b' } });
  assert.equal(await call('HoldoutScoringIsClaimed', input, store(held, claim('2026-12-02'))), true);
  assert.equal(await call('HoldoutScoringIsClaimed', input, store(held, claim('2026-12-03'))), false);
});

test('a finding keeps the marking its exposure role requires', async () => {
  const exposure = role => store({ ref: { type: 'Exposure', id: 'e' }, revision: 1, properties: { role } });
  const ref = { type: 'Exposure', id: 'e' };
  assert.equal(await call('FindingKeepsMarkings', { exposure: ref, markings: [] }, exposure('development')), true);
  for (const role of ['walk_forward_oos', 'out_of_sample', 'diagnostic']) {
    assert.equal(await call('FindingKeepsMarkings', { exposure: ref, markings: [] }, exposure(role)), false, role);
    assert.equal(await call('FindingKeepsMarkings', { exposure: ref, markings: ['FOLD_VALIDATION'] }, exposure(role)), true, role);
  }
  assert.equal(await call('FindingKeepsMarkings', { exposure: ref, markings: ['FOLD_VALIDATION'] }, exposure('holdout_scored')), false);
  assert.equal(await call('FindingKeepsMarkings', { exposure: ref, markings: ['SEALED_HOLDOUT'] }, exposure('holdout_scored')), true);
});

test('a published claim is recorded as disputed only with an earlier look that was not its own scoring', async () => {
  const exposure = (over, owner = 'study-a') => store({
    ref: { type: 'Exposure', id: 'e' }, revision: 1,
    properties: { firstDay: '2026-11-01', lastDay: '2026-11-30', marketId: 'binance-usdm', role: 'out_of_sample', exposedSince: '2026-12-02T02:01:35Z', ...over },
    links: { study: [{ ref: { type: 'Study', id: owner } }] },
  });
  const input = { exposure: { type: 'Exposure', id: 'e' }, study, market, firstDay: '2026-11-01', lastDay: '2026-11-30', claimedAt: '2026-12-02T15:03:49Z' };
  assert.equal(await call('ExposureContradictsClaim', input, exposure({})), true);
  assert.equal(await call('ExposureContradictsClaim', input, exposure({ role: 'development' }, 'study-b')), true, 'its own earlier look counts');
  assert.equal(await call('ExposureContradictsClaim', input, exposure({ role: 'holdout_scored' }, 'study-b')), false, 'its own scoring is what the claim is about');
  assert.equal(await call('ExposureContradictsClaim', input, exposure({ role: 'holdout_scored' })), true, 'another study scoring the days counts');
  assert.equal(await call('ExposureContradictsClaim', input, exposure({ exposedSince: '2026-12-03T00:00:00Z' })), false, 'a later exposure is not a contradiction');
  assert.equal(await call('ExposureContradictsClaim', input, exposure({ firstDay: '2026-10-01', lastDay: '2026-10-31' })), false, 'other days');
  assert.equal(await call('ExposureContradictsClaim', input, exposure({ marketId: 'binance-spot' })), false, 'another market');
});

test('what a look does to a claim', () => {
  const claim = { firstDay: '2026-12-01', lastDay: '2026-12-31', claimedAt: '2026-12-01T00:00:00Z' };
  const scored = { ...claim, state: 'scored', scoredAt: '2026-12-20T00:00:00Z' }, accepted = { ...claim, state: 'accepted' };
  const look = (since, over) => ({ own: false, role: 'development', firstDay: '2026-12-01', lastDay: '2026-12-31', since, ...over });
  const own = over => ({ own: true, role: 'holdout_scored', ...over });
  const before = '2026-11-01T00:00:00Z', between = '2026-12-05T00:00:00Z', after = '2026-12-25T00:00:00Z';
  for (const [name, state, seen, expected] of [
    ['someone had looked before the claim', accepted, look(before), 'disputed'],
    ['its own study had looked before the claim', accepted, look(before, own({ role: 'development' })), 'disputed'],
    ['its own study had scored it before claiming it', accepted, look(before, own()), 'disputed'],
    ['the same, found after it was scored', scored, look(before, own({ role: 'development' })), 'disputed'],
    ['someone else, found after it was scored', scored, look(before), 'disputed'],
    ['its own study scores all of it', accepted, look(between, own()), 'scored'],
    ['a wider score still covers it', accepted, look(between, own({ firstDay: '2026-11-01' })), 'scored'],
    ['its own study scores part of it', accepted, look(between, own({ lastDay: '2026-12-30' })), 'broken'],
    ['its own study peeks', accepted, look(between, own({ role: 'diagnostic' })), 'broken'],
    ['someone else scores it', accepted, look(between, { role: 'holdout_scored' }), 'broken'],
    ['someone looked between claim and score', scored, look(between), 'broken'],
    ['its own study peeked between claim and score', scored, look(between, own({ role: 'development' })), 'broken'],
    ['looks after the score are harmless', scored, look(after), undefined],
    ['also its own', scored, look(after, own({ role: 'diagnostic' })), undefined],
    ['a look at the instant of the claim is not before it', accepted, look(claim.claimedAt, own()), 'scored'],
  ]) assert.equal(standingAfter(state, seen), expected, name);
});

test('a look declared live is after every claim on record, whatever the clock says', () => {
  const claim = { state: 'accepted', firstDay: '2026-12-01', lastDay: '2026-12-01', claimedAt: '2126-01-01T00:00:00Z' };
  assert.equal(standingAfter(claim, { own: true, role: 'holdout_scored', firstDay: '2026-12-01', lastDay: '2026-12-01' }), 'scored');
});

test('study states only move forward', async () => {
  const at = state => store({ ref: study, revision: 1, properties: { state } });
  const allowed = [['planned', 'running'], ['running', 'reported']];
  for (const from of ['planned', 'running', 'reported', 'superseded']) for (const to of ['planned', 'running', 'reported', 'superseded'])
    assert.equal(await call('StudyMayMoveTo', { study, state: to }, at(from)), allowed.some(([f, t]) => f === from && t === to), `${from} -> ${to}`);
});

test('only a live claim with no exposed day can be withdrawn', async () => {
  const claim = { type: 'HoldoutClaim', id: 'claim-of-study-b' };
  const at = (state, record) => store({ ref: claim, revision: 1, properties: { state, marketId: 'binance-usdm', firstDay: '2026-12-01', lastDay: '2026-12-02' } }, record);
  const held = month('binance-usdm:2026-12', { reserved: { 1: 'study-b', 2: 'study-b' } });
  assert.equal(await call('ClaimMayBeWithdrawn', { claim }, at('accepted', held)), true);
  assert.equal(await call('ClaimMayBeWithdrawn', { claim }, at('accepted', month('binance-usdm:2026-12', { reserved: { 1: 'study-b' }, exposed: [2] }))), false);
  for (const state of ['disputed', 'scored', 'withdrawn', 'broken']) assert.equal(await call('ClaimMayBeWithdrawn', { claim }, at(state, held)), false, state);
});

test('no relation fans out with time: every many-side is bounded by studies or by months', () => {
  const perDay = [...model.links.values()].filter(l => /Day/.test(l.apiName) || [l.from.type, l.to.type].includes('MarketDay'));
  assert.deepEqual(perDay.map(l => l.apiName), [], 'a link per day would pass the engine\'s complete-read limit');
});
