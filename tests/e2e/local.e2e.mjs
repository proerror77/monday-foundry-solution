// Runs against its own throwaway Compose project, so it can never touch the environment you use.
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { environment } from '../../scripts/environment.mjs';
import { artifacts } from '../../scripts/build.mjs';
import { evidence, importStudies } from '../../scripts/import-studies.mjs';
import { panorama, recordClouds } from '../../scripts/panorama.mjs';
import { document } from '../../src/ontology.mjs';

const backups = mkdtempSync(join(tmpdir(), 'monday-backups-'));
const env = environment('monday-foundry-e2e', 3399, { backups });
const next = new URL('../../solution-next/', import.meta.url);
const market = { type: 'Market', id: 'binance-usdm' };
const study = id => ({ type: 'Study', id });
let operator, runner, agent, reader;
const refused = (status, pattern) => error => { assert.equal(error.status, status, error.message); if (pattern) assert.match(error.message, pattern); return true; };

const connect = async () => { [operator, runner, agent, reader] = await Promise.all(['operator', 'study-runner', 'research-agent', 'cloud-reader'].map(name => env.client(name))); };
before(async () => {
  env.reset({ quiet: true });
  await env.up({ quiet: true });
  await connect();
  await importStudies(operator);
}, { timeout: 420_000 });
after(() => { env.reset({ quiet: true }); for (const folder of [next, backups]) rmSync(folder, { recursive: true, force: true }); });

const plan = async (id, client = runner) => client.apply('RegisterStudy', { id, title: id, question: 'test question', boundary: 'out_of_boundary_diagnostic', state: 'planned' });
const range = (firstDay, lastDay) => ({ market, firstDay, lastDay });

test('the real November sequence: the untouched claim is refused, then recorded as disputed', async () => {
  const november = range('2026-11-01', '2026-11-30');
  const report = await runner.call('MarketDayReport', november);
  assert.equal(report.untouched, false);
  assert.deepEqual(report.days, { untouched: 0, reserved: 0, exposed: 30 });
  const looked = report.exposures.map(e => [e.study, e.role, e.exposedSince]);
  assert.deepEqual(looked.sort(), [
    ['oi-fast-trend', 'out_of_sample', '2026-12-02T00:28:16Z'],
    ['oi-fast-trend', 'out_of_sample', '2026-12-02T02:01:35Z'],
    ['oi-vol-sequence', 'holdout_scored', '2026-12-02T08:12:51Z'],
    ['oi-vol-sequence', 'holdout_scored', '2026-12-02T15:03:49Z'],
  ]);
  assert.deepEqual(report.claims, [{ id: 'oi-vol-sequence-nov-untouched', study: 'oi-vol-sequence', state: 'disputed' }]);

  await plan('november-again');
  await assert.rejects(
    runner.apply('ClaimUntouchedHoldout', { id: 'november-again', title: 'November again', study: study('november-again'), ...november, statement: 'untouched' }),
    refused(409, /already exposed or are reserved/));
  assert.equal(await operator.object('HoldoutClaim', 'november-again'), undefined, 'a refused claim leaves nothing behind');

  const contradictions = await operator.linked({ type: 'HoldoutClaim', id: 'oi-vol-sequence-nov-untouched' }, 'contradictedBy', 'Exposure');
  assert.deepEqual(contradictions.map(e => e.ref.id), ['oi-fast-trend-nov']);
});

test('relations can be walked from a hypothesis to the evidence behind it', async () => {
  const hypothesis = { type: 'Hypothesis', id: 'long-liquidation-cascade-short' };
  const findings = await operator.linked(hypothesis, 'findings', 'Finding');
  assert.ok(findings.length >= 2);
  const exposure = (await operator.linked(findings[0].ref, 'exposure', 'Exposure'))[0];
  const owner = (await operator.linked(exposure.ref, 'study', 'Study'))[0];
  const evidence = await operator.linked(owner.ref, 'evidence', 'Evidence');
  assert.ok(evidence.every(e => /^[a-f0-9]{64}$/.test(e.ref.id)));
  assert.deepEqual((await operator.linked(study('oi-vol-sequence'), 'buildsOn', 'Study')).map(s => s.ref.id), ['oi-fast-trend']);
  assert.equal((await operator.object('Study', 'oi-fast-trend')).properties.state, 'superseded');
});

test('claim, score, and reservation', async () => {
  const days = range('2027-01-01', '2027-01-03');
  await plan('claimer'); await plan('rival');
  await runner.apply('ClaimUntouchedHoldout', { id: 'claim-1', title: 'c', study: study('claimer'), ...days, statement: 'untouched' });
  await assert.rejects(runner.apply('ClaimUntouchedHoldout', { id: 'claim-2', title: 'c', study: study('rival'), ...range('2027-01-03', '2027-01-04'), statement: 'untouched' }), refused(409, /reserved/));
  await assert.rejects(runner.apply('RecordExposure', { id: 'rival-look', title: 'l', study: study('rival'), ...days, role: 'development' }), refused(409, /Another Study has reserved/));
  await assert.rejects(runner.apply('RecordExposure', { id: 'rival-score', title: 'l', study: study('rival'), ...range('2027-01-05', '2027-01-05'), role: 'holdout_scored' }), refused(409, /Claim every day/));
  await runner.apply('RecordExposure', { id: 'claimer-score', title: 's', study: study('claimer'), ...days, role: 'holdout_scored' });
  assert.equal((await operator.object('HoldoutClaim', 'claim-1')).properties.state, 'scored');
  assert.deepEqual((await operator.linked({ type: 'HoldoutClaim', id: 'claim-1' }, 'scoredBy', 'Exposure')).map(e => e.ref.id), ['claimer-score']);
  const lifecycle = (await operator.query({ type: 'HoldoutClaimStateLog', where: { processId: 'claim-1' } })).items.map(l => l.properties.newState);
  assert.deepEqual(lifecycle.sort(), ['accepted', 'scored']);
  assert.deepEqual((await runner.call('MarketDayReport', days)).days, { untouched: 0, reserved: 0, exposed: 3 });
});

test('peeking at your own reserved days breaks the claim and forfeits the score', async () => {
  const days = range('2027-02-01', '2027-02-02');
  await plan('peeker');
  await runner.apply('ClaimUntouchedHoldout', { id: 'claim-peek', title: 'c', study: study('peeker'), ...days, statement: 'untouched' });
  await runner.apply('RecordExposure', { id: 'peek', title: 'p', study: study('peeker'), ...range('2027-02-01', '2027-02-01'), role: 'development' });
  assert.equal((await operator.object('HoldoutClaim', 'claim-peek')).properties.state, 'broken');
  await assert.rejects(runner.apply('RecordExposure', { id: 'peek-score', title: 's', study: study('peeker'), ...days, role: 'holdout_scored' }), refused(409, /Claim every day/));
  await assert.rejects(runner.apply('WithdrawHoldoutClaim', { claim: { type: 'HoldoutClaim', id: 'claim-peek' } }), refused(409));
  assert.deepEqual((await runner.call('MarketDayReport', days)).days, { untouched: 1, reserved: 0, exposed: 1 }, 'a broken claim lets go of the days nobody looked at');
  await plan('after-peeker');
  await runner.apply('ClaimUntouchedHoldout', { id: 'claim-after-peek', title: 'c', study: study('after-peeker'), ...range('2027-02-02', '2027-02-02'), statement: 'untouched' });
});

test('a claim is scored whole or not at all', async () => {
  const days = range('2027-12-01', '2027-12-04');
  await plan('partial');
  await runner.apply('ClaimUntouchedHoldout', { id: 'claim-partial', title: 'c', study: study('partial'), ...days, statement: 'untouched' });
  await assert.rejects(runner.apply('RecordExposure', { id: 'partial-score', title: 's', study: study('partial'), ...range('2027-12-01', '2027-12-02'), role: 'holdout_scored' }), refused(409, /Claim every day/));
  await runner.apply('RecordExposure', { id: 'whole-score', title: 's', study: study('partial'), ...days, role: 'holdout_scored' });
  assert.deepEqual((await runner.call('MarketDayReport', days)).days, { untouched: 0, reserved: 0, exposed: 4 });
});

test('a withdrawn claim frees its days', async () => {
  const days = range('2027-03-01', '2027-03-02');
  await plan('withdrawer');
  await runner.apply('ClaimUntouchedHoldout', { id: 'claim-w', title: 'c', study: study('withdrawer'), ...days, statement: 'untouched' });
  await runner.apply('WithdrawHoldoutClaim', { claim: { type: 'HoldoutClaim', id: 'claim-w' } });
  assert.equal((await operator.object('HoldoutClaim', 'claim-w')).properties.state, 'withdrawn');
  assert.deepEqual((await runner.call('MarketDayReport', days)).days, { untouched: 2, reserved: 0, exposed: 0 });
  await runner.apply('ClaimUntouchedHoldout', { id: 'claim-w2', title: 'c', study: study('withdrawer'), ...days, statement: 'untouched' });
});

test('a fact discovered late is never refused; it disputes the claim that relied on its absence', async () => {
  const days = range('2027-04-01', '2027-04-02');
  await plan('trusting'); await plan('forgotten');
  await runner.apply('ClaimUntouchedHoldout', { id: 'claim-late', title: 'c', study: study('trusting'), ...days, statement: 'untouched' });
  await runner.apply('RecordExposure', { id: 'late-score', title: 's', study: study('trusting'), ...days, role: 'holdout_scored' });
  await operator.apply('ImportExposure', { id: 'forgotten-look', title: 'f', study: study('forgotten'), ...range('2027-04-02', '2027-04-02'), role: 'development', exposedSince: '2026-01-01T00:00:00Z', basis: 'merged_report' });
  assert.equal((await operator.object('HoldoutClaim', 'claim-late')).properties.state, 'disputed');
  assert.deepEqual((await operator.linked({ type: 'HoldoutClaim', id: 'claim-late' }, 'contradictedBy', 'Exposure')).map(e => e.ref.id), ['forgotten-look']);
});

test('a study cannot hide its own earlier look: found late, it disputes the claim', async () => {
  const days = range('2028-02-01', '2028-02-03');
  await plan('own-past');
  await runner.apply('ClaimUntouchedHoldout', { id: 'claim-own-past', title: 'c', study: study('own-past'), ...days, statement: 'untouched' });
  await runner.apply('RecordExposure', { id: 'own-past-score', title: 's', study: study('own-past'), ...days, role: 'holdout_scored' });
  await operator.apply('ImportExposure', { id: 'own-past-look', title: 'l', study: study('own-past'), ...days, role: 'development', exposedSince: '2026-01-01T00:00:00Z', basis: 'merged_report' });
  assert.equal((await operator.object('HoldoutClaim', 'claim-own-past')).properties.state, 'disputed');
  assert.deepEqual((await operator.linked({ type: 'HoldoutClaim', id: 'claim-own-past' }, 'contradictedBy', 'Exposure')).map(e => e.ref.id), ['own-past-look']);
});

test('a look between the claim and its score, found late, breaks the claim', async () => {
  const days = range('2028-03-01', '2028-03-02');
  await plan('between-holder'); await plan('between-looker');
  await runner.apply('ClaimUntouchedHoldout', { id: 'claim-between', title: 'c', study: study('between-holder'), ...days, statement: 'untouched' });
  await delay(20);
  const seen = new Date().toISOString();
  await delay(20);
  await runner.apply('RecordExposure', { id: 'between-score', title: 's', study: study('between-holder'), ...days, role: 'holdout_scored' });
  await operator.apply('ImportExposure', { id: 'after-look', title: 'a', study: study('between-looker'), ...days, role: 'diagnostic', exposedSince: new Date().toISOString(), basis: 'uncommitted_report' });
  assert.equal((await operator.object('HoldoutClaim', 'claim-between')).properties.state, 'scored', 'a look after the score is harmless');
  await operator.apply('ImportExposure', { id: 'between-look', title: 'b', study: study('between-looker'), ...days, role: 'development', exposedSince: seen, basis: 'uncommitted_report' });
  assert.equal((await operator.object('HoldoutClaim', 'claim-between')).properties.state, 'broken');
});

test('an imported partial score breaks the claim and frees the rest', async () => {
  const days = range('2028-04-01', '2028-04-04');
  await plan('part-importer');
  await runner.apply('ClaimUntouchedHoldout', { id: 'claim-part', title: 'c', study: study('part-importer'), ...days, statement: 'untouched' });
  await delay(20);
  await operator.apply('ImportExposure', { id: 'part-score', title: 's', study: study('part-importer'), ...range('2028-04-01', '2028-04-02'), role: 'holdout_scored', exposedSince: new Date().toISOString(), basis: 'uncommitted_report' });
  assert.equal((await operator.object('HoldoutClaim', 'claim-part')).properties.state, 'broken');
  assert.deepEqual((await runner.call('MarketDayReport', days)).days, { untouched: 2, reserved: 0, exposed: 2 });
});

test('a disputed claim is found from every month it covers', async () => {
  await plan('wide-report');
  await operator.apply('RecordDisputedClaim', {
    id: 'claim-wide-report', title: 'c', study: study('wide-report'), ...range('2026-11-01', '2027-08-31'), statement: 'untouched',
    claimedAt: '2026-12-03T00:00:00Z', exposure: { type: 'Exposure', id: 'oi-fast-trend-nov' },
  });
  assert.deepEqual((await runner.call('MarketDayReport', range('2027-08-01', '2027-08-31'))).claims, [{ id: 'claim-wide-report', study: 'wide-report', state: 'disputed' }]);
  assert.deepEqual((await runner.call('MarketDayReport', range('2027-08-01', '2027-08-31'))).days, { untouched: 31, reserved: 0, exposed: 0 }, 'a disputed claim holds nothing');
});

test('a look at days someone else reserved breaks that claim', async () => {
  const days = range('2027-05-01', '2027-05-01');
  await plan('holder'); await plan('trespasser');
  await runner.apply('ClaimUntouchedHoldout', { id: 'claim-held', title: 'c', study: study('holder'), ...days, statement: 'untouched' });
  await operator.apply('ImportExposure', { id: 'trespass', title: 't', study: study('trespasser'), ...days, role: 'development', exposedSince: new Date().toISOString(), basis: 'uncommitted_report' });
  assert.equal((await operator.object('HoldoutClaim', 'claim-held')).properties.state, 'broken');
});

test('a late fact about part of a claim frees the rest of it', async () => {
  const days = range('2028-01-01', '2028-01-10');
  await plan('wide'); await plan('narrow');
  await runner.apply('ClaimUntouchedHoldout', { id: 'claim-wide', title: 'c', study: study('wide'), ...days, statement: 'untouched' });
  await operator.apply('ImportExposure', { id: 'narrow-look', title: 'n', study: study('narrow'), ...range('2028-01-04', '2028-01-05'), role: 'development', exposedSince: '2026-01-01T00:00:00Z', basis: 'merged_report' });
  assert.equal((await operator.object('HoldoutClaim', 'claim-wide')).properties.state, 'disputed');
  assert.deepEqual((await runner.call('MarketDayReport', days)).days, { untouched: 8, reserved: 0, exposed: 2 });
});

test('two simultaneous claims on the same days: exactly one wins', async () => {
  const days = range('2027-06-01', '2027-06-05');
  await Promise.all(['racer-1', 'racer-2', 'racer-3'].map(id => plan(id)));
  const results = await Promise.allSettled(['racer-1', 'racer-2', 'racer-3'].map(id =>
    runner.apply('ClaimUntouchedHoldout', { id: `claim-${id}`, title: 'c', study: study(id), ...days, statement: 'untouched' })));
  assert.equal(results.filter(r => r.status === 'fulfilled').length, 1, JSON.stringify(results.map(r => r.reason?.message)));
  for (const r of results) if (r.status === 'rejected') assert.equal(r.reason.status, 409, r.reason.message);
  assert.deepEqual((await runner.call('MarketDayReport', days)).days, { untouched: 0, reserved: 5, exposed: 0 });
});

test('independent claims that meet in one month all succeed, and a range may cross months', async () => {
  const claims = [['early', '2027-10-01', '2027-10-05'], ['late', '2027-10-20', '2027-10-25'], ['crossing', '2027-10-30', '2027-11-02'],
    ...Array.from({ length: 7 }, (_, n) => [`single-${n}`, `2027-10-${String(10 + n)}`, `2027-10-${String(10 + n)}`])];
  for (const [id] of claims) await plan(`meet-${id}`);
  await Promise.all(claims.map(([id, first, last]) =>
    runner.apply('ClaimUntouchedHoldout', { id: `meet-${id}`, title: 'c', study: study(`meet-${id}`), ...range(first, last), statement: 'untouched' })));
  assert.deepEqual((await runner.call('MarketDayReport', range('2027-10-01', '2027-11-30'))).days, { untouched: 39, reserved: 22, exposed: 0 });
  const held = async () => (await operator.object('MarketMonth', 'binance-usdm:2027-10')).properties.reservedDays;
  assert.deepEqual((await held()).filter(r => r.study === 'meet-crossing').map(r => r.day), [30, 31]);
  await runner.apply('WithdrawHoldoutClaim', { claim: { type: 'HoldoutClaim', id: 'meet-early' } });
  assert.deepEqual((await held()).map(r => r.day), [10, 11, 12, 13, 14, 15, 16, 20, 21, 22, 23, 24, 25, 30, 31], 'withdrawing one claim leaves the others');
});

test('the relation graph opens from every kind of object a person starts at', async () => {
  for (const object of [market, { type: 'MarketMonth', id: 'binance-usdm:2026-11' }, study('oi-vol-sequence'), { type: 'Hypothesis', id: 'long-liquidation-cascade-short' }, { type: 'HoldoutClaim', id: 'oi-vol-sequence-nov-untouched' }]) {
    const graph = await operator.service('explore_graph', { object, depth: 1 });
    assert.ok(graph.nodes.length > 1 && graph.edges.length > 0, object.type);
  }
  const november = await operator.service('explore_graph', { object: { type: 'MarketMonth', id: 'binance-usdm:2026-11' }, depth: 2 });
  for (const id of ['oi-fast-trend', 'oi-vol-sequence', 'oi-vol-sequence-nov-untouched']) assert.ok(november.nodes.some(n => n.ref.id === id), id);
});

test('a retried request is the same request; reused with other input it is refused', async () => {
  await plan('retrier');
  const input = { id: 'retry-look', title: 'r', study: study('retrier'), ...range('2027-07-01', '2027-07-02'), role: 'development' };
  const first = await runner.apply('RecordExposure', input, 'fixed-request');
  assert.deepEqual(await runner.apply('RecordExposure', input, 'fixed-request'), first);
  assert.equal((await operator.linked(study('retrier'), 'exposures', 'Exposure')).length, 1);
  await assert.rejects(runner.apply('RecordExposure', { ...input, role: 'diagnostic' }, 'fixed-request'), refused(409));
});

test('each identity can do exactly its own job', async () => {
  const look = { id: 'no', title: 'n', study: study('oi-fast-trend'), ...range('2027-08-01', '2027-08-01'), role: 'development' };
  for (const [action, input] of [
    ['ImportExposure', { ...look, exposedSince: '2026-01-01T00:00:00Z', basis: 'merged_report' }],
    ['RecordDisputedClaim', { id: 'no', title: 'n', study: study('oi-vol-sequence'), ...range('2026-11-01', '2026-11-02'), statement: 's', claimedAt: '2026-12-03T00:00:00Z', exposure: { type: 'Exposure', id: 'oi-fast-trend-nov' } }],
    ['RegisterMarket', { id: 'other', title: 'o', venue: 'v', product: 'p' }],
    ['SupersedeStudy', { study: study('oi-vol-sequence'), revision: 1, by: study('oi-fast-trend') }],
  ]) await assert.rejects(runner.apply(action, input), refused(403), `study-runner ${action}`);
  for (const [action, input] of [['RegisterStudy', { id: 'no', title: 'n', question: 'q', boundary: 'canonical_campaign', state: 'planned' }], ['RecordExposure', look]])
    await assert.rejects(agent.apply(action, input), refused(403), `research-agent ${action}`);
  const stranger = await env.client('stranger');
  await assert.rejects(stranger.query({ type: 'Study' }), refused(403));
  await assert.rejects(stranger.call('MarketDayReport', range('2026-11-01', '2026-11-02')), refused(403));
});

test('marked outcomes never reach the candidate generator, and cannot be laundered', async () => {
  const findings = async c => (await c.query({ type: 'Finding', limit: 100 })).items;
  const all = await findings(operator);
  const marked = all.filter(f => f.properties.markings.length);
  assert.ok(marked.length > 0 && all.length > marked.length);
  assert.deepEqual((await findings(agent)).map(f => f.ref.id).sort(), all.filter(f => !f.properties.markings.length).map(f => f.ref.id).sort());
  assert.equal(await agent.object('Finding', marked[0].ref.id), undefined);
  for (const [object, link] of [[(await operator.linked(marked[0].ref, 'exposure', 'Exposure'))[0].ref, 'findings'], [(await operator.linked(marked[0].ref, 'hypothesis', 'Hypothesis'))[0].ref, 'findings']])
    assert.ok(!(await agent.linked(object, link, 'Finding')).some(f => f.ref.id === marked[0].ref.id), 'no path around the marking');
  assert.ok((await agent.call('MarketDayReport', range('2026-11-01', '2026-11-30'))).exposures.length >= 2, 'who looked is not an outcome');
  await assert.rejects(runner.apply('RecordFinding', {
    id: 'laundered', title: 'l', statement: 'validation result without its marking', verdict: 'supports', markings: [],
    exposure: { type: 'Exposure', id: 'oi-vol-sequence-wf' }, hypothesis: { type: 'Hypothesis', id: 'oi-volatility-sequence-edge' }, costModel: { type: 'CostModel', id: 'taker-20bps' },
  }), refused(409, /must carry the marking/));
});

// Where Monday runs. Every account, host and address is invented; 203.0.113.0/24 is reserved for examples.
const cloud = { id: 'gcp:example', title: 'gcp example', provider: 'gcp' };
const inCloud = (type, id) => ({ type, id: type === 'OpenPort' ? `gcp:example:${id}` : `gcp:${id}` });
const machine = (id, over) => ({ id: `gcp:${id}`, title: id, zone: 'zone-a', state: 'running', labels: [], publicAddress: true, ...over });
const gone = (id, over) => ({ id: `gcp:${id}`, state: 'deleted', ...over });
const opening = (id, on, over) => ({ id: `gcp:example:${id}`, title: id, protocol: 'tcp', ports: '22', sources: ['203.0.113.0/24'], openToEveryone: false, hosts: on.map(h => `gcp:${h}`), ...over });
const volume = (id, on, over) => ({ id: `gcp:${id}`, title: id, kind: 'disk', location: 'zone-a', sizeGb: 10, outlivesHost: true, hosts: on.map(h => `gcp:${h}`), ...over });
let hour = Date.parse('2026-01-01T00:00:00Z');
const nextHour = () => new Date(hour += 3_600_000).toISOString();
const record = (over = {}, client = reader) => client.apply('RecordCloudReading', { account: cloud, readAt: nextHour(), hosts: [], formerHosts: [], openPorts: [], storage: [], ...over });
const ends = async (object, link, as) => (await operator.linked(object, link, as)).map(item => item.ref.id).sort();
const CLOUD_TYPES = ['CloudAccount', 'Host', 'OpenPort', 'Storage'];
const cloudRevisions = async () => Object.fromEntries(await Promise.all(CLOUD_TYPES.map(async type =>
  [type, Object.fromEntries((await operator.query({ type, limit: 100 })).items.map(i => [i.ref.id, i.revision]))])));
const steady = { hosts: [machine('a'), machine('b')], openPorts: [opening('ssh', ['a', 'b'])], storage: [volume('data', ['a']), { ...volume('bucket', []), kind: 'bucket' }] };

test('a reading records what a cloud account holds, and how it hangs together', async () => {
  await record({ ...steady, formerHosts: [gone('old', { zone: 'zone-b', createdBy: 'someone', createdAt: '2025-12-01T00:00:00Z', deletedBy: 'someone', deletedAt: '2025-12-02T00:00:00Z' }), gone('unnamed')] });
  const account = { type: 'CloudAccount', id: 'gcp:example' };
  assert.deepEqual(await ends(account, 'hosts', 'Host'), ['gcp:a', 'gcp:b'], 'only hosts that exist');
  assert.deepEqual(await ends(account, 'openPorts', 'OpenPort'), ['gcp:example:ssh']);
  assert.deepEqual(await ends(account, 'storage', 'Storage'), ['gcp:bucket', 'gcp:data']);
  assert.deepEqual(await ends(inCloud('OpenPort', 'ssh'), 'hosts', 'Host'), ['gcp:a', 'gcp:b']);
  assert.deepEqual(await ends(inCloud('Host', 'a'), 'storage', 'Storage'), ['gcp:data']);
  assert.deepEqual(await ends(inCloud('Host', 'b'), 'openPorts', 'OpenPort'), ['gcp:example:ssh']);
  const { title, zone, deletedBy, accountId } = (await operator.object('Host', 'gcp:old')).properties;
  assert.deepEqual({ title, zone, deletedBy, accountId }, { title: 'gcp:old', zone: 'zone-b', deletedBy: 'someone', accountId: 'gcp:example' });
  assert.equal((await operator.object('Host', 'gcp:unnamed')).properties.zone, 'unknown', 'what nobody recorded is not guessed');
  const graph = await operator.service('explore_graph', { object: account, depth: 2 });
  for (const id of ['gcp:a', 'gcp:b', 'gcp:example:ssh', 'gcp:data', 'gcp:bucket']) assert.ok(graph.nodes.some(n => n.ref.id === id), id);
});

test('a second reading changes only what changed', async () => {
  const before = await cloudRevisions();
  await record(steady);
  assert.deepEqual(await cloudRevisions(), { ...before, CloudAccount: { 'gcp:example': before.CloudAccount['gcp:example'] + 1 } }, 'the account says when it was read');
  assert.equal((await operator.object('CloudAccount', 'gcp:example')).properties.lastReadAt, new Date(hour).toISOString());
  await record({ ...steady, hosts: [machine('a', { state: 'stopped', publicAddress: false }), machine('b')] });
  const after = await cloudRevisions();
  assert.deepEqual({ ...after, CloudAccount: 0 }, { ...before, Host: { ...before.Host, 'gcp:a': before.Host['gcp:a'] + 1 }, CloudAccount: 0 });
  assert.deepEqual(await ends({ type: 'CloudAccount', id: 'gcp:example' }, 'hosts', 'Host'), ['gcp:a', 'gcp:b'], 'a stopped host still exists');
  await record(steady);
});

test('what is no longer there keeps its record and leaves the relations', async () => {
  const account = { type: 'CloudAccount', id: 'gcp:example' };
  const host = async id => (await operator.object('Host', `gcp:${id}`)).properties;
  await record({ hosts: [machine('a')], openPorts: [], storage: [volume('data', [])] });
  assert.equal((await host('b')).state, 'missing', 'gone, and nobody is on record as deleting it');
  assert.equal((await operator.object('OpenPort', 'gcp:example:ssh')).properties.state, 'closed');
  assert.equal((await operator.object('Storage', 'gcp:bucket')).properties.state, 'gone');
  assert.deepEqual(await ends(account, 'hosts', 'Host'), ['gcp:a']);
  assert.deepEqual(await ends(account, 'openPorts', 'OpenPort'), []);
  assert.deepEqual(await ends(account, 'storage', 'Storage'), ['gcp:data']);
  assert.deepEqual(await ends(inCloud('OpenPort', 'ssh'), 'hosts', 'Host'), []);
  assert.deepEqual(await ends(inCloud('Host', 'a'), 'storage', 'Storage'), [], 'a detached disk');

  const by = { deletedAt: '2026-01-01T05:00:00Z', deletedBy: 'someone' };
  await record({ hosts: [machine('a')], formerHosts: [gone('b', { title: 'not its name', zone: 'elsewhere', ...by })], storage: [volume('data', [])] });
  const { title, zone, state, deletedBy } = await host('b');
  assert.deepEqual({ title, zone, state, deletedBy }, { title: 'b', zone: 'zone-a', state: 'deleted', deletedBy: 'someone' }, 'what was read while it existed stays');
  await record({ hosts: [machine('a')], formerHosts: [gone('b', { state: 'missing' })], storage: [volume('data', [])] });
  assert.equal((await host('b')).state, 'deleted', 'known to be deleted, it does not become missing');

  await record(steady);
  assert.equal((await host('b')).state, 'running', 'what the cloud lists is there');
  assert.equal((await operator.object('OpenPort', 'gcp:example:ssh')).properties.state, 'open');
  assert.deepEqual(await ends(inCloud('OpenPort', 'ssh'), 'hosts', 'Host'), ['gcp:a', 'gcp:b']);
  assert.deepEqual(await ends(account, 'storage', 'Storage'), ['gcp:bucket', 'gcp:data']);
});

test('creation is recorded once: a later reading adds who, and keeps when', async () => {
  const known = (over) => ({ ...steady, hosts: [machine('a', over), machine('b')] });
  await record(known({ createdAt: '2025-11-01T00:00:00.500Z' }));
  await record(known({ createdAt: '2025-11-01T00:00:00.500Z', createdBy: 'someone' }));
  await record(steady);
  await record({ ...steady, hosts: [machine('b')], storage: [], formerHosts: [gone('a', { createdAt: '2025-11-01T00:00:09Z', createdBy: 'someone', deletedAt: '2026-01-01T09:00:00Z', deletedBy: 'other' })], openPorts: [opening('ssh', ['b'])] });
  const { createdAt, createdBy, deletedBy } = (await operator.object('Host', 'gcp:a')).properties;
  assert.deepEqual({ createdAt, createdBy, deletedBy }, { createdAt: '2025-11-01T00:00:00.500Z', createdBy: 'someone', deletedBy: 'other' });
  await record(steady);
});

test('what is learned later about a host that is gone fills what was unknown, and nothing else', async () => {
  const late = async () => { const { title, zone, machineType, createdBy } = (await operator.object('Host', 'gcp:late')).properties; return { title, zone, machineType, createdBy }; };
  const end = { deletedAt: '2026-01-01T00:00:00.000Z', deletedBy: 'someone' };
  await record({ ...steady, formerHosts: [gone('late', { zone: 'r-1', ...end })] });
  assert.deepEqual(await late(), { title: 'gcp:late', zone: 'r-1', machineType: undefined, createdBy: undefined });
  await record({ ...steady, formerHosts: [gone('late', { title: 'its name', zone: 'r-1a', machineType: 'big', createdAt: '2025-12-31T23:30:00.000Z', createdBy: 'maker', ...end })] });
  assert.deepEqual(await late(), { title: 'its name', zone: 'r-1a', machineType: 'big', createdBy: 'maker' });
  await record({ ...steady, formerHosts: [gone('late', { title: 'another name', zone: 'r-2', machineType: 'small', createdBy: 'other', ...end })] });
  assert.deepEqual(await late(), { title: 'its name', zone: 'r-1a', machineType: 'big', createdBy: 'maker' });
  await record({ ...steady, formerHosts: [gone('unnamed', { title: 'named now', zone: 'r-9' })] });
  const { title, zone } = (await operator.object('Host', 'gcp:unnamed')).properties;
  assert.deepEqual({ title, zone }, { title: 'named now', zone: 'r-9' });
});

test('the panorama answers which cloud, which host does what, what is open, what is kept, and what is gone', async () => {
  const other = { id: 'aliyun:example', title: 'aliyun example', provider: 'aliyun' };
  await record({
    hosts: [machine('a', { labels: ['role=collector'], machineType: 'small' }), machine('b', { state: 'stopped', publicAddress: false })],
    openPorts: [opening('ssh', ['a'], { sources: ['0.0.0.0/0'], openToEveryone: true }), opening('web', ['a', 'b'], { ports: '80' }),
      opening('private', ['a'], { ports: '1-9', sources: ['10.128.0.0/9', '172.16.0.0/12', '192.168.1.0/24'] }), opening('named', ['a'], { ports: '10', sources: ['tag:proxy', 'group:sg-9', 'account:robot'] }),
      opening('mixed', ['a'], { ports: '11', sources: ['10.128.0.0/9', `172.${32}.0.0/16`] })],
    storage: [volume('data', ['a']), volume('boot', ['a'], { outlivesHost: false, sizeGb: 20 }), volume('loose', []), { id: 'gcp:bucket', title: 'bucket', kind: 'bucket', location: 'x', lastWrittenAt: '2026-01-02T00:00:00.000Z', hosts: [] }],
    formerHosts: [
      gone('months-ago', { title: 'months ago', createdAt: '2025-01-01T00:00:00.000Z', deletedAt: '2025-06-01T00:00:00.000Z', deletedBy: 'someone' }),
      gone('lately', { title: 'lately', createdAt: '2025-12-01T00:00:00.000Z', deletedAt: '2025-12-30T00:00:00.000Z', deletedBy: 'someone' }),
      gone('unknown-age', { deletedAt: '2025-12-31T00:00:00.000Z', deletedBy: 'someone' }),
      gone('half-a-day', { title: 'half a day', createdAt: '2025-12-31T00:00:00.000Z', deletedAt: '2025-12-31T12:00:00.000Z', deletedBy: 'someone' }),
      gone('vanished', { title: 'vanished', state: 'missing', createdAt: '2025-12-01T00:00:00.000Z' }), gone('vanished-later', { title: 'vanished later', state: 'missing', createdAt: '2025-12-02T00:00:00.000Z' }),
      gone('quick-1', { createdAt: '2026-01-02T01:00:00.000Z', deletedAt: '2026-01-02T01:20:00.000Z' }), gone('quick-2', { createdAt: '2026-01-02T02:00:00.000Z', deletedAt: '2026-01-02T02:10:00.000Z' }),
      gone('quick-long-ago', { createdAt: '2025-12-20T01:00:00.000Z', deletedAt: '2025-12-20T01:20:00.000Z' }),
    ],
  });
  await record({ account: other });
  const view = await panorama(reader, Date.parse('2026-01-03T00:00:00Z'));
  assert.deepEqual(view.map(a => a.title), ['aliyun example', 'gcp example']);
  assert.deepEqual(view[0].hosts, []);
  const { hosts, unattached, buckets, deleted, missing, cameAndWent, lastReadAt } = view[1];
  assert.equal(lastReadAt, new Date(hour - 3_600_000).toISOString());
  assert.deepEqual(hosts, [
    { title: 'a', state: 'running', zone: 'zone-a', machineType: 'small', labels: ['role=collector'], publicAddress: true, openToEveryone: ['tcp 22'], openToSome: ['tcp 11', 'tcp 80'], openInside: ['tcp 1-9', 'tcp 10'],
      disks: [{ title: 'boot', sizeGb: 20, outlivesHost: false }, { title: 'data', sizeGb: 10, outlivesHost: true }] },
    { title: 'b', state: 'stopped', zone: 'zone-a', labels: [], publicAddress: false, openToEveryone: [], openToSome: ['tcp 80'], openInside: [], disks: [] },
  ]);
  assert.deepEqual(unattached, [{ title: 'loose', sizeGb: 10, outlivesHost: true }]);
  assert.deepEqual(buckets, [{ title: 'bucket', lastWrittenAt: '2026-01-02T00:00:00.000Z' }]);
  assert.deepEqual(deleted.map(h => [h.title, h.deletedBy]), [['half a day', 'someone'], ['gcp:unknown-age', 'someone'], ['lately', 'someone'], ['gcp:old', 'someone']],
    'in the last ninety days, newest first, without those that lived less than half a day');
  assert.deepEqual(missing, ['vanished later', 'vanished'], 'newest first');
  assert.equal(cameAndWent, 2, 'in the last day');
  await record({ account: other, openPorts: [], storage: [] });
  await record(steady);
});

test('recording the clouds: each account by itself, and nothing from a reading that could not be completed', async () => {
  const before = await cloudRevisions();
  const at = nextHour();
  const asked = [];
  const read = async (account, run, lastRead) => {
    asked.push([account.provider, await lastRead(`${account.provider}:example`)]);
    if (account.provider === 'aliyun') throw new Error('no answer');
    return { account: cloud, readAt: at, formerHosts: [], ...steady };
  };
  const results = await recordClouds(reader, [{ provider: 'aliyun' }, { provider: 'gcp' }], { read, run: async () => { throw new Error('not used'); } });
  assert.deepEqual(results.map(r => [r.provider, r.recorded, r.error?.message]), [['aliyun', undefined, 'no answer'], ['gcp', 'gcp:example', undefined]]);
  assert.match(asked[1][1], /^2026-01-/, 'the reader is told when the account was last read');
  const after = await cloudRevisions();
  assert.equal(after.CloudAccount['aliyun:example'], before.CloudAccount['aliyun:example']);
  assert.equal(after.CloudAccount['gcp:example'], before.CloudAccount['gcp:example'] + 1);
});

test('a reading that is late or not whole is refused and changes nothing', async () => {
  const before = await cloudRevisions();
  const other = { ...cloud, id: 'gcp:other', title: 'other' };
  for (const [over, message] of [
    [{ readAt: '2025-12-31T00:00:00Z' }, /later reading/], [{ readAt: '2099-01-01T00:00:00Z' }, /from the future/],
    [{ openPorts: [opening('ssh', ['nowhere'])] }, /only its own hosts/], [{ account: other }, /touches no other account/],
    [{ formerHosts: [gone('a')] }, /repeats nothing/],
  ]) await assert.rejects(record({ ...steady, ...over }), refused(409, message), JSON.stringify(over));
  for (const over of [{ hosts: [machine('a', { state: 'deleted' })] }, { hosts: [machine('a', { note: 'x' })] }, { hosts: [{ id: 'gcp:a' }] }, { account: { ...cloud, provider: 'elsewhere' } }])
    await assert.rejects(record({ ...steady, ...over }), refused(400), JSON.stringify(over));
  assert.deepEqual(await cloudRevisions(), before);
  assert.equal(await operator.object('CloudAccount', 'gcp:other'), undefined);
});

test('only the cloud reader and you can see where Monday runs, and the cloud reader sees nothing else', async () => {
  const host = { type: 'Host', id: 'gcp:a' }, all = type => ({ op: 'query', query: { type } });
  /** Every way an identity could come to see objects of a type: how many it sees, or that it is refused. */
  const ways = async (client, type) => Promise.all([
    client.query({ type }).then(r => r.items.length),
    client.query({ type, asOf: { knowledgeAt: new Date().toISOString() } }).then(r => r.items.length),
    client.service('evaluate_set', { set: all(type) }).then(r => r.items.length),
    client.service('aggregate_set', { set: all(type), metrics: { n: { op: 'count' } } }).then(r => r.items.reduce((sum, item) => sum + item.metrics.n, 0)),
  ].map(way => way.catch(error => { assert.equal(error.status, 403, error.message); return 0; })));
  for (const type of ['Host', 'Study']) assert.ok((await ways(operator, type)).every(n => n > 0), `you see every ${type}, or this check proves nothing`);
  for (const [name, client] of [['study-runner', runner], ['research-agent', agent]]) {
    for (const type of CLOUD_TYPES) assert.deepEqual(await ways(client, type), [0, 0, 0, 0], `${name} ${type}`);
    await assert.rejects(client.linked({ type: 'CloudAccount', id: 'gcp:example' }, 'hosts', 'Host'), refused(403));
    await assert.rejects(client.service('explore_graph', { object: host, depth: 1 }), refused(403));
    await assert.rejects(client.service('edit_history', { object: host }), refused(403));
    await assert.rejects(record(steady, client), refused(403));
  }
  for (const type of ['Study', 'Exposure', 'Finding', 'Evidence', 'StudyStateLog']) assert.deepEqual(await ways(reader, type), [0, 0, 0, 0], `cloud-reader ${type}`);
  await assert.rejects(reader.service('explore_graph', { object: study('oi-vol-sequence'), depth: 1 }), refused(403));
  for (const [action, input] of [['RegisterMarket', { id: 'no', title: 'n', venue: 'v', product: 'p' }], ['RegisterStudy', { id: 'no', title: 'n', question: 'q', boundary: 'canonical_campaign', state: 'planned' }]])
    await assert.rejects(reader.apply(action, input), refused(403), action);
  assert.ok((await ways(reader, 'Host')).every(n => n > 0));
});

test('bad input is refused, and values keep their types', async () => {
  await plan('typed');
  for (const over of [{ firstDay: '2026-02-30', lastDay: '2026-03-01' }, { firstDay: '2026-03-02', lastDay: '2026-03-01' }, { firstDay: '2025-01-01', lastDay: '2026-12-31' }])
    await assert.rejects(runner.apply('RecordExposure', { id: 'bad-range', title: 'b', study: study('typed'), market, role: 'development', ...over }), refused(409, /real UTC calendar days/));
  await assert.rejects(runner.apply('RecordExposure', { id: 'bad-role', title: 'b', study: study('typed'), ...range('2027-09-01', '2027-09-01'), role: 'whatever' }), refused(400));
  await assert.rejects(operator.apply('RegisterEvidence', { id: 'not-a-digest', title: 'e', kind: 'report', location: 'x', committed: true }), refused(400));
  await assert.rejects(runner.apply('RecordExposure', { id: 'no-study', title: 'b', study: study('does-not-exist'), ...range('2027-09-01', '2027-09-01'), role: 'development' }), refused(404));
  assert.equal(await operator.object('Exposure', 'no-study'), undefined);
});

test('history answers what was known before a correction', async () => {
  const before = new Date().toISOString(); await delay(50);
  const current = await operator.object('Study', 'claimer');
  await runner.apply('MoveStudy', { study: study('claimer'), revision: current.revision, state: 'running' });
  await assert.rejects(runner.apply('MoveStudy', { study: study('claimer'), revision: current.revision, state: 'running' }), refused(409));
  assert.equal((await operator.object('Study', 'claimer')).properties.state, 'running');
  const past = await operator.query({ type: 'Study', where: { id: 'claimer' }, asOf: { knowledgeAt: before } });
  assert.equal(past.items[0].properties.state, 'planned');
  const log = (await operator.query({ type: 'StudyStateLog', where: { processId: 'claimer' }, limit: 10 })).items.map(l => [l.properties.oldState, l.properties.newState]);
  assert.deepEqual(log.sort(), [[null, 'planned'], ['planned', 'running']].sort());
});

test('tokens: wrong audience, wrong issuer, expired, tampered and missing are all refused', async () => {
  const status = async token => (await fetch(`${env.base}/identity`, { headers: token ? { authorization: `Bearer ${token}` } : {} })).status;
  assert.equal(await status(await env.token('operator')), 200);
  const good = await env.token('operator');
  for (const [name, token] of [
    ['missing', undefined], ['audience', await env.token('operator', { audience: 'other' })], ['issuer', await env.token('operator', { issuer: 'https://elsewhere.invalid/' })],
    ['expired', await env.token('operator', { ttl: '-1m' })], ['tampered', good.slice(0, -6) + 'AAAAAA'],
  ]) assert.equal(await status(token), 401, name);
  const readOnly = (await import('../../scripts/environment.mjs')).client(env.base, await env.token('operator', { scope: 'ontology:read' }));
  await assert.rejects(readOnly.apply('RegisterMarket', { id: 'ro', title: 'r', venue: 'v', product: 'p' }), refused(403));
});

test('isolation: one loopback port, no route out, no privileges, no secrets in the environment', async () => {
  for (const service of ['postgres', 'gateway', 'worker', 'indexer', 'bootstrap', 'edge']) {
    const { HostConfig: host, Config: config, NetworkSettings: net } = env.inspect(service);
    assert.equal(host.ReadonlyRootfs, true, service);
    assert.deepEqual(host.CapDrop, ['ALL'], service);
    assert.ok(host.SecurityOpt.includes('no-new-privileges:true'), service);
    assert.equal(host.Privileged, false, service);
    assert.notEqual(config.User, '', `${service} must not run as root`); assert.notEqual(config.User.split(':')[0], '0', service);
    assert.ok(host.Memory > 0 && host.PidsLimit > 0, service);
    const networks = Object.keys(net.Networks);
    assert.deepEqual(networks.sort(), (service === 'edge' ? ['core', 'edge'] : ['core']).map(n => `${env.project}_${n}`), service);
    const published = Object.values(net.Ports ?? {}).flat().filter(Boolean);
    if (service === 'edge') assert.ok(published.every(p => p.HostIp === '127.0.0.1' && p.HostPort === '3399') && published.length === 1);
    else assert.deepEqual(published, [], `${service} publishes a port`);
    assert.ok(!config.Env.some(e => /password=|secret=|postgres:\/\//i.test(e.replace(/_FILE=.*/, ''))), `${service} environment`);
    assert.ok(!JSON.stringify(host.Binds ?? []).includes('signing-key'), `${service} must not see the private key`);
  }
  const network = JSON.parse(execFileSync('docker', ['network', 'inspect', `${env.project}_core`], { encoding: 'utf8' }))[0];
  assert.equal(network.Internal, true);
  // Plain TCP, so an open port counts as reachable whatever it speaks.
  const reaches = (service, host, port) => env.exec(service, 'node', '-e',
    `const c=require('node:net').connect(${port},${JSON.stringify(host)});c.setTimeout(4000,()=>process.exit(0));c.on('error',()=>process.exit(0));c.on('connect',()=>process.exit(7))`).status === 7;
  for (const service of ['gateway', 'worker', 'indexer']) {
    assert.ok(reaches(service, 'postgres', 5432), `${service} must reach its database, or this check proves nothing`);
    for (const [host, port] of [['example.com', 443], ['1.1.1.1', 443], ['host.docker.internal', 5439], ['192.168.65.254', 5439]])
      assert.ok(!reaches(service, host, port), `${service} reached ${host}:${port}`);
  }
});

test('the runtime database role cannot change definitions, grants, policies or bypass row security', () => {
  const sql = query => spawnSync('docker', ['exec', '-e', 'PGPASSWORD=' + execFileSync('cat', [`${env.dir}/secrets/monday_runtime_password`], { encoding: 'utf8' }).trim(), env.inspect('postgres').Id,
    'psql', '-h', '127.0.0.1', '-U', 'monday_runtime', '-d', 'monday', '-v', 'ON_ERROR_STOP=1', '-Atc', query], { encoding: 'utf8' });
  for (const statement of [
    `INSERT INTO eigos_monday.resource_grants VALUES ('x','y','z')`, `UPDATE eigos_monday.ontology SET release=release`, `DELETE FROM eigos_monday.object_policies`,
    `INSERT INTO eigos_monday.security_memberships VALUES ('x','marking','SEALED_HOLDOUT')`, `DROP TABLE eigos_monday.objects`, `CREATE TABLE public.x(a int)`, `ALTER TABLE eigos_monday.objects DISABLE ROW LEVEL SECURITY`,
  ]) assert.notEqual(sql(statement).status, 0, statement);
  assert.equal(sql('SELECT count(*) FROM eigos_monday.objects').stdout.trim(), '0', 'without a verified owner, row security hides every row');
  assert.equal(sql(`SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname='monday_runtime'`).stdout.trim(), 'f');
});

const everyRevision = async () => Object.fromEntries(await Promise.all([...CLOUD_TYPES, 'Study', 'Exposure', 'HoldoutClaim', 'Finding', 'Evidence', 'Dataset', 'Hypothesis', 'Market', 'MarketMonth', 'CostModel'].map(async type =>
  [type, (await operator.query({ type, limit: 100 })).items.map(i => [i.ref.id, i.revision]).sort()])));
const release = () => execFileSync('docker', ['exec', env.inspect('postgres').Id, 'psql', '-U', 'postgres', '-d', 'monday', '-Atc', 'SELECT release FROM eigos_monday.ontology'], { encoding: 'utf8' }).trim();

test('importing the same studies twice changes nothing', async () => {
  const before = await everyRevision();
  await importStudies(operator);
  assert.deepEqual(await everyRevision(), before);
});

test('an import that disagrees with the record is refused, not merged', async () => {
  const changed = async (edit, message) => {
    const other = structuredClone(evidence);
    edit(other.studies);
    await assert.rejects(importStudies(operator, other), message);
  };
  await changed(([first]) => { first.exposures[0].role = 'diagnostic'; }, /Exposure oi-fast-trend-oct.role is recorded as "development"/);
  await changed(([first]) => { first.findings[0].costModel = 'maker-10bps'; }, /Finding oi-fast-trend-b19-oct.costModel is recorded as "taker-20bps", not "maker-10bps"/);
  await changed(([first]) => { first.findings[0].exposure = 'oi-fast-trend-nov'; first.findings[0].markings = []; }, /Finding oi-fast-trend-b19-oct.exposure is recorded as "oi-fast-trend-oct"/);
  await changed(([first, second]) => { second.exposures.push(first.exposures[0]); second.exposedSince = first.exposedSince; second.exposures = second.exposures.slice(-1); second.disputedClaims = []; second.findings = []; }, /Exposure oi-fast-trend-oct.study is recorded as "oi-fast-trend", not "oi-vol-sequence"/);
  await changed(([, second]) => { second.disputedClaims[0].contradictedBy = 'oi-fast-trend-oct'; }, /HoldoutClaim oi-vol-sequence-nov-untouched.exposure is recorded as "oi-fast-trend-nov"/);
});

test('a backup taken while others write is consistent and proven to restore', { timeout: 120_000 }, async () => {
  await Promise.all(Array.from({ length: 8 }, (_, n) => plan(`busy-${n}`)));
  const writing = Array.from({ length: 8 }, (_, n) => runner.apply('ClaimUntouchedHoldout', { id: `busy-${n}`, title: 'c', study: study(`busy-${n}`), ...range(`2029-01-${String(n + 1).padStart(2, '0')}`, `2029-01-${String(n + 1).padStart(2, '0')}`), statement: 'untouched' }));
  const [made] = await Promise.all([env.backup(), ...writing]);
  assert.ok(made.proven);
  for (const file of [made.file, made.file.replace(/\.dump$/, '.json')]) assert.equal(statSync(file).mode & 0o777, 0o600, file);
  assert.equal(statSync(join(backups, env.project)).mode & 0o777, 0o700);
});

test('a damaged backup is refused before anything is touched', { timeout: 120_000 }, async () => {
  const before = await everyRevision();
  const { file } = await env.backup();
  const bytes = readFileSync(file);
  writeFileSync(file, Buffer.concat([bytes.subarray(0, -1), Buffer.from([bytes.at(-1) ^ 1])]));
  await assert.rejects(env.restore(file, { quiet: true }), /does not match its record/);
  assert.deepEqual(await everyRevision(), before);
});

test('a backup names the engine that wrote the ledger, and only that engine restores it', { timeout: 120_000 }, async () => {
  const psql = sql => execFileSync('docker', ['exec', env.inspect('postgres').Id, 'psql', '-U', 'postgres', '-d', 'monday', '-Atc', sql], { encoding: 'utf8' }).trim();
  const current = psql(`SELECT obj_description('eigos_monday'::regnamespace)`);
  assert.match(current, /^engine [a-f0-9]{64}$/, 'the ledger itself says so');
  const before = await everyRevision();
  psql(`COMMENT ON SCHEMA eigos_monday IS 'engine ${'0'.repeat(64)}'`);
  const { file } = await env.backup();
  psql(`COMMENT ON SCHEMA eigos_monday IS '${current}'`);
  await assert.rejects(env.restore(file, { quiet: true }), /another engine build/);
  assert.deepEqual(await everyRevision(), before);
});

test('a backup restores everything into an empty environment, and the rules still hold', { timeout: 300_000 }, async () => {
  const past = new Date().toISOString(); await delay(50);
  const moved = await operator.object('Study', 'busy-0');
  await runner.apply('MoveStudy', { study: moved.ref, revision: moved.revision, state: 'running' });
  const before = await everyRevision(), published = release();
  const { file } = await env.backup();
  env.reset({ quiet: true });
  await env.restore(file, { quiet: true });
  await connect();
  assert.deepEqual(await everyRevision(), before);
  assert.equal(release(), published);
  assert.equal((await operator.query({ type: 'Study', where: { id: 'busy-0' }, asOf: { knowledgeAt: past } })).items[0].properties.state, 'planned', 'history');
  assert.deepEqual((await agent.query({ type: 'Finding', limit: 100 })).items.filter(f => f.properties.markings.length), [], 'markings');
  await assert.rejects(agent.apply('RegisterStudy', { id: 'no', title: 'n', question: 'q', boundary: 'canonical_campaign', state: 'planned' }), refused(403), 'grants');
  await assert.rejects(runner.apply('ClaimUntouchedHoldout', { id: 'restored', title: 'r', study: study('november-again'), ...range('2026-11-10', '2026-11-11'), statement: 'untouched' }), refused(409), 'guards');
  await plan('after-restore');
  await runner.apply('ClaimUntouchedHoldout', { id: 'after-restore', title: 'r', study: study('after-restore'), ...range('2029-02-01', '2029-02-02'), statement: 'untouched' });
});

test('a restore keeps what it replaces, down to the last acknowledged write', { timeout: 300_000 }, async () => {
  const { file } = await env.backup();
  await plan('only-in-the-newer-record');
  const acknowledged = [];
  let writing = true;
  const writer = (async () => {
    for (let n = 0; writing; n += 1) await plan(`late-${n}`).then(() => acknowledged.push(`late-${n}`), () => delay(50));
  })();
  while (acknowledged.length < 12) await delay(20);
  const { replaced } = await env.restore(file, { quiet: true });
  writing = false;
  await writer;
  await connect();
  assert.equal(await operator.object('Study', 'only-in-the-newer-record'), undefined);
  const missing = [];
  for (const id of acknowledged) if (!await operator.object('Study', id)) missing.push(id);
  assert.ok(missing.length > 10, `${missing.length} writes were replaced, so this check proves something`);
  await env.restore(replaced, { quiet: true });
  await connect();
  assert.ok(await operator.object('Study', 'only-in-the-newer-record'), 'the replaced record can be brought back');
  for (const id of missing) assert.ok(await operator.object('Study', id), `${id} was acknowledged and lost`);
});

test('a full stop and start keeps the record, the identities and the release', { timeout: 300_000 }, async () => {
  const before = await everyRevision(), published = release();
  env.compose(['down'], { quiet: true });
  await env.up({ quiet: true });
  assert.deepEqual(await everyRevision(), before);
  assert.equal(release(), published, 'nothing changed, so nothing is published');
  assert.equal(env.outdated(), false);
  await importStudies(operator);
  assert.deepEqual(await everyRevision(), before);
  await assert.rejects(runner.apply('ClaimUntouchedHoldout', { id: 'after-restart', title: 'a', study: study('november-again'), ...range('2026-11-10', '2026-11-11'), statement: 'untouched' }), refused(409));
});

test('a changed definition upgrades in place: records stay, and the import still changes nothing', { timeout: 300_000 }, async () => {
  const before = await everyRevision(), published = release();
  const changed = structuredClone(document);
  changed.version = '999.0.0';
  changed.objectTypes.find(type => type.apiName === 'Study').properties.note = { description: 'Note', schema: { type: 'string' }, required: false };
  mkdirSync(next, { recursive: true });
  for (const [name, bytes] of Object.entries(artifacts(changed))) writeFileSync(new URL(name, next), bytes);
  await env.up({ quiet: true, solution: 'solution-next' });
  assert.notEqual(release(), published);
  assert.equal(env.outdated(), true, 'going back to the committed definition is a change too, so the command line backs up first');
  assert.deepEqual(await everyRevision(), before);
  await importStudies(operator);
  assert.deepEqual(await everyRevision(), before);
  await assert.rejects(runner.apply('ClaimUntouchedHoldout', { id: 'after-upgrade', title: 'a', study: study('november-again'), ...range('2026-11-10', '2026-11-11'), statement: 'untouched' }), refused(409));
  assert.deepEqual((await agent.query({ type: 'Finding', limit: 100 })).items.filter(f => f.properties.markings.length), [], 'markings survive the upgrade');
  await assert.rejects(agent.apply('RegisterStudy', { id: 'no', title: 'n', question: 'q', boundary: 'canonical_campaign', state: 'planned' }), refused(403));
  env.compose(['down'], { quiet: true });
  assert.equal(env.outdated(), true, 'also when it is stopped');
});
