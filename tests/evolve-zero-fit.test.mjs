import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { promisify } from 'node:util';
import { canonical } from '@mdn-foundry/engine/packages/core/identity.js';
import { proposeTraining, zeroFitTraining } from '../research-pipeline/research_proposal.mjs';
import { sha } from '../research-pipeline/research_outputs.mjs';

const day = 86400000;
const iso = time => new Date(time).toISOString();

async function fixture(t, flat = false) {
  const dir = await mkdtemp(join(tmpdir(), 'zero-fit-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, 'PLAN.json');
  const plan = {
    studyId: 'study:sample', hypothesisId: 'hyp:sample', planVersionId: 'plan:sample:v1', version: '1',
    title: 'Test', problem: 'Compare', hypothesis: 'Sign', feature: 'lag', budgetRef: 'budget:sample',
    trainingStages: ['supervised_return', 'offline_dqn'], methods: 'DQN', dependencies: 'Python', validationProtocol: 'Frozen',
    addressedDirectiveRefs: [], directiveComplianceRationale: 'First plan', purgeMs: day, sealedFromMs: 4 * day,
  };
  const records = new Map([[plan.budgetRef, { budgetId: plan.budgetRef }],
    ['parent', { snapshotId: 'parent', hash: 'f'.repeat(64), coverageFrom: iso(day), coverageTo: iso(4 * day) }]]);
  for (const split of ['train', 'inner_development']) {
    const startMs = split === 'train' ? day : 3 * day;
    const endMs = startMs + day;
    const datasetVersionId = 'snapshot:' + split;
    const rows = [[0, 1000], [1, 30], [-2, 5], [1, 15], [-2, -45]].map(([signal, forwardBps], i) => ({
      signal: flat ? 0 : signal, forwardBps, availableMs: startMs, decisionMs: startMs + i, realizedMs: startMs + i + 1,
    }));
    const raw = JSON.stringify({ feature: plan.feature, split, rows });
    await mkdir(join(dir, split));
    await writeFile(join(dir, split, 'view.json'), raw);
    const lineage = JSON.stringify({ parent: 'parent', parentHash: 'f'.repeat(64), feature: plan.feature, split,
      sealedFromMs: plan.sealedFromMs });
    records.set(datasetVersionId, { snapshotId: datasetVersionId, hash: sha(raw),
      coverageFrom: iso(startMs), coverageTo: iso(endMs), lineage });
    plan[split] = { datasetVersionId, snapshotDigest: sha(raw), startMs, endMs };
  }
  await writeFile(file, JSON.stringify(plan));
  const query = async ({ type, where }) => {
    const id = Object.values(where)[0];
    return { items: records.has(id) ? [{ ref: { type, id }, properties: records.get(id) }] : [] };
  };
  await proposeTraining({ query, async apply(action, { study, ...input }) {
    if (action === 'CreateStudy') records.set(input.studyId, { ...input, state: 'Proposed' });
    if (action === 'RegisterHypothesis') records.set(input.hypothesisId, { ...input, studyRef: study.id });
    if (action === 'StartStudyPlanning') records.get(study.id).state = 'Planning';
    if (action === 'SubmitResearchPlan') {
      records.set(input.planVersionId, { ...input, studyRef: study.id, approvalState: 'proposed' });
      records.get(study.id).state = 'AwaitingPlanApproval';
    }
  } }, file);
  await rm(join(dir, 'inner_development', 'view.json'));
  return { dir, file, plan, records, query, run: () => zeroFitTraining({ query }, file) };
}

test('CLI emits canonical, reproducible training diagnostics and sends only queries', async t => {
  const h = await fixture(t);
  const server = createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const { query, action, organization, ontology } = JSON.parse(Buffer.concat(chunks));
    assert.equal(organization, 'monday');
    assert.equal(ontology, 'MondayV2');
    assert.equal(req.url, '/ontology/query');
    assert.equal(action, undefined);
    res.end(JSON.stringify(await h.query(query)));
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  const token = join(h.dir, 'research.token');
  await writeFile(token, 'fixture');
  const { stdout } = await promisify(execFile)(process.execPath,
    ['research-pipeline/research.mjs', 'training', 'zero-fit', h.file],
    { env: { ...process.env, FOUNDRY_URL: 'http://127.0.0.1:' + server.address().port, FOUNDRY_RESEARCH_TOKEN_FILE: token } });
  assert.equal(stdout, canonical(await h.run()));
  const d = JSON.parse(stdout);
  assert.equal(d.method, 'zero_fit');
  assert.equal(d.scope, 'train');
  assert.equal(d.diagnosticOnly, true);
  assert.equal(d.planDigest, sha(await readFile(h.file)));
  assert.equal(d.datasetVersionRef, h.plan.train.datasetVersionId);
  assert.equal(d.snapshotDigest, h.plan.train.snapshotDigest);
  assert.equal(d.codeDigest, h.records.get(h.plan.planVersionId).codeDigest);
  assert.deepEqual([d.sampleCount, d.executedCount, d.flatCount, d.longCount, d.shortCount], [5, 4, 1, 2, 2]);
  assert.equal(d.meanGrossBps, 17);
  assert.deepEqual(d.primary, { roundTripBps: 15, meanCostBps: 12, meanNetBps: 5,
    nonlossCount: 3, lossCount: 1, safetyScore: 0.75, worstExecutedBps: -20, maxAdditiveDrawdownBps: 20 });
  assert.deepEqual(d.stress, { roundTripBps: 25, meanCostBps: 20, meanNetBps: -3,
    nonlossCount: 2, lossCount: 2, safetyScore: 0.5, worstExecutedBps: -30, maxAdditiveDrawdownBps: 40 });
});

test('constant zero signals need no fit and give no executions, fees or nonloss credit', async t => {
  const h = await fixture(t, true);
  const initial = await h.run();
  assert.equal(initial.executedCount, 0);
  assert.equal(initial.primary.worstExecutedBps, null);
  assert.equal(initial.primary.safetyScore, 0);
  assert.equal(initial.primary.meanCostBps, 0);
  assert.equal(initial.stress.meanNetBps, 0);
  h.records.get(h.plan.studyId).state = 'Executing';
  const v = h.records.get(h.plan.planVersionId);
  v.approvalState = 'approved';
  v.approvedBy = 'operator';
  assert.deepEqual(await h.run(), initial);
  v.approvedBy = v.proposedBy;
  await assert.rejects(h.run(), /Inconsistent/);
});

test('reject stale plan, source, directives, view bytes and mismatched lifecycle before producing evidence', async t => {
  const h = await fixture(t);
  const { studyId, planVersionId } = h.plan;
  for (const [id, field, value] of [
    [studyId, 'state', 'Stopped'], [studyId, 'owner', 'another'], [planVersionId, 'approvalState', 'approved'],
    [planVersionId, 'budgetRef', 'budget:other'], [planVersionId, 'codeDigest', '0'.repeat(64)],
    [planVersionId, 'dependencies', '{}'], [planVersionId, 'addressedDirectiveRefs', ['other']],
    ['parent', 'coverageTo', iso(2 * day)], ['snapshot:train', 'hash', '0'.repeat(64)],
    ['snapshot:inner_development', 'lineage', '{}'],
  ]) {
    const row = h.records.get(id);
    const before = row[field];
    row[field] = value;
    await assert.rejects(h.run(), /Inconsistent|does not bind|coverage|lineage/);
    row[field] = before;
  }
  await writeFile(h.file, JSON.stringify(h.plan) + '\n');
  await assert.rejects(h.run(), /does not bind/);
  await writeFile(h.file, JSON.stringify(h.plan));
  await writeFile(join(h.dir, 'train', 'view.json'), '{}');
  await assert.rejects(h.run(), /view validation/);
});
