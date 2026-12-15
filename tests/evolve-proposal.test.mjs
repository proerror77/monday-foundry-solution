import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { promisify } from 'node:util';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { proposeTraining, zeroFitTraining } from '../research-pipeline/research_proposal.mjs';
import { sha } from '../research-pipeline/research_outputs.mjs';

const sequence = ['CreateStudy', 'RegisterHypothesis', 'StartStudyPlanning', 'SubmitResearchPlan'];
const day = 86400000;
const iso = time => new Date(time).toISOString();

async function harness(t) {
  const dir = await mkdtemp(join(tmpdir(), 'evolve-proposal-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, 'PLAN.json');
  const plan = {
    studyId: 'study:example', hypothesisId: 'hyp:example', planVersionId: 'plan:example:v1', version: '1',
    title: 'Test', problem: 'Predict returns', hypothesis: 'Past returns help', feature: 'lag',
    trainingStages: ['supervised_return', 'offline_dqn'], methods: 'Supervised DL and offline DQN', dependencies: 'Python', validationProtocol: 'Freeze both arms and compare after costs.',
    addressedDirectiveRefs: ['d:1', 'd:2'], directiveComplianceRationale: 'Apply costs equally.',
    budgetRef: 'budget:example', purgeMs: day, sealedFromMs: 4 * day,
  };
  const rows = new Map([[plan.budgetRef, { budgetId: plan.budgetRef }],
    ['source', { snapshotId: 'source', hash: 'a'.repeat(64), coverageFrom: iso(day), coverageTo: iso(4 * day) }]]);
  const viewPath = split => join(dir, split, 'view.json');
  async function view(split, change) {
    const startMs = split === 'train' ? day : 3 * day;
    const endMs = startMs + day;
    const data = { split, feature: plan.feature, rows: [1, 2].map(i => ({
      availableMs: startMs, decisionMs: startMs + (i - 1) * day / 3, realizedMs: startMs + i * day / 3,
      signal: i, forwardBps: i,
    })) };
    change?.(data);
    const raw = JSON.stringify(data);
    const snapshotId = 'snapshot:' + split;
    await mkdir(join(dir, split), { recursive: true });
    await writeFile(viewPath(split), raw);
    plan[split] = { datasetVersionId: snapshotId, snapshotDigest: sha(raw), startMs, endMs };
    const lineage = JSON.stringify({ parent: 'source', parentHash: 'a'.repeat(64), split,
      feature: plan.feature, sealedFromMs: plan.sealedFromMs });
    rows.set(snapshotId, { snapshotId, hash: sha(raw), coverageFrom: iso(startMs), coverageTo: iso(endMs), lineage });
  }
  await view('train');
  await view('inner_development');
  const save = () => writeFile(file, JSON.stringify(plan));
  await save();
  const actions = [];
  const client = {
    async query({ type, where, cursor, filter }) {
      if (type === 'LearningDirective') {
        assert.deepEqual(where, { status: 'active' });
        assert.deepEqual(filter.predicates.map(p => p.predicate.value), ['SEALED_HOLDOUT', 'FOLD_VALIDATION']);
        const id = cursor ? 'd:2' : 'd:1';
        return { items: [{ ref: { type, id }, properties: { directiveId: id, status: 'active', markings: [] } }],
          cursor: cursor ? undefined : 'next' };
      }
      const id = Object.values(where)[0];
      return { items: rows.has(id) ? [{ ref: { type, id }, properties: rows.get(id) }] : [] };
    },
    async apply(action, { study, ...input }, requestId) {
      assert.equal(action, sequence[Math.min(actions.length, sequence.length - 1)]);
      assert.match(requestId, /^[a-f0-9]{64}$/);
      actions.push(action);
      if (action === 'CreateStudy') rows.set(input.studyId, { ...input, state: 'Proposed' });
      else {
        assert.deepEqual(study, { type: 'Study', id: plan.studyId });
        if (action === 'RegisterHypothesis') rows.set(input.hypothesisId, { ...input, studyRef: study.id });
        if (action === 'StartStudyPlanning') rows.get(study.id).state = 'Planning';
        if (action === 'SubmitResearchPlan') {
          rows.set(input.planVersionId, { ...input, studyRef: study.id, approvalState: 'proposed' });
          rows.get(study.id).state = 'AwaitingPlanApproval';
        }
      }
    },
  };
  return { dir, file, plan, rows, actions, client, save, view, viewPath, run: () => proposeTraining(client, file) };
}

test('CLI submits only for review, reconciles a lost write and reads back the same plan', async t => {
  const h = await harness(t);
  const requests = [];
  const server = createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const { action, query, input, requestId, organization, ontology } = JSON.parse(Buffer.concat(chunks));
    assert.equal(organization, 'monday');
    assert.equal(ontology, 'MondayV2');
    assert.equal(req.headers.authorization, 'Bearer test-research');
    if (!action) return res.end(JSON.stringify(await h.client.query(query)));
    requests.push(action);
    await h.client.apply(action, input, requestId);
    if (action === 'RegisterHypothesis') return res.destroy();
    res.end('{}');
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  const token = join(h.dir, 'research.token');
  await writeFile(token, 'test-research');
  const run = () => promisify(execFile)(process.execPath, ['research-pipeline/research.mjs', 'training', 'propose', h.file],
    { env: { ...process.env, FOUNDRY_URL: 'http://127.0.0.1:' + server.address().port, FOUNDRY_RESEARCH_TOKEN_FILE: token } });
  await assert.rejects(run());
  assert.deepEqual(requests, sequence.slice(0, 2));
  const receipt = JSON.parse((await run()).stdout);
  assert.deepEqual(JSON.parse((await run()).stdout), receipt);
  assert.deepEqual(requests, sequence);
  const workerDigest = sha(await readFile('research-pipeline/evolve_endpoint.py'));
  const transportDigest = sha(await readFile('research-pipeline/evolve_colab.py'));
  const codeDigest = digest({ workerDigest, transportDigest });
  const planDigest = sha(await readFile(h.file));
  assert.deepEqual(receipt, { studyId: h.plan.studyId, hypothesisId: h.plan.hypothesisId,
    planVersionId: h.plan.planVersionId, state: 'proposed', planDigest, workerDigest, transportDigest, codeDigest });
  const saved = h.rows.get(h.plan.planVersionId);
  assert.equal(saved.codeDigest, codeDigest);
  assert.deepEqual(saved.datasetVersionRefs, ['snapshot:train', 'snapshot:inner_development']);
  assert.deepEqual(saved.addressedDirectiveRefs, h.plan.addressedDirectiveRefs);
  assert.equal(JSON.parse(saved.dependencies).planDigest, planDigest);
  assert.deepEqual(JSON.parse(saved.dependencies).trainingStages, h.plan.trainingStages);
  assert.equal('modelKind' in JSON.parse(saved.dependencies), false);
  assert.equal(h.rows.get(h.plan.studyId).state, 'AwaitingPlanApproval');
});

for (const action of sequence) {
  test('resume after ' + action + ' requires the same inputs and never duplicates a write', async t => {
    const h = await harness(t);
    const apply = h.client.apply;
    h.client.apply = async (...args) => {
      await apply(...args);
      if (args[0] === action) throw new Error('lost response');
    };
    await assert.rejects(h.run(), /lost response/);
    const before = [...h.actions];
    h.plan.problem = 'changed';
    await h.save();
    await assert.rejects(h.run(), /does not bind/);
    assert.deepEqual(h.actions, before);
    h.plan.problem = 'Predict returns';
    await h.save();
    assert.equal((await h.run()).state, 'proposed');
    assert.deepEqual(h.actions, sequence);
  });
}

for (const [name, change, reason] of [
  ['missing recipe', h => delete h.plan.trainingStages, /trainingStages/],
  ['conflicting model family', h => h.plan.modelKind = 'dlrl_dqn_v1', /modelKind/],
  ['empty recipe', h => h.plan.trainingStages = [], /trainingStages/],
  ['non-string stage', h => h.plan.trainingStages = [42], /trainingStages/],
  ['unknown stage', h => h.plan.trainingStages = ['ridge'], /trainingStages/],
  ['duplicate stage', h => h.plan.trainingStages = ['offline_dqn', 'offline_dqn'], /trainingStages/],
  ['reordered recipe', h => h.plan.trainingStages.reverse(), /trainingStages/],
  ['missing budget', h => h.rows.delete(h.plan.budgetRef), /Missing budget/],
  ['directive on second page omitted', h => h.plan.addressedDirectiveRefs.pop(), /active directives/],
  ['blank rationale', h => h.plan.directiveComplianceRationale = ' ', /Incomplete/],
  ['extra train fields', h => h.plan.train.rawRows = [], /snapshot fields/],
  ['extra development fields', h => h.plan.inner_development.path = '/private', /snapshot fields/],
  ['duplicate snapshot', h => h.plan.train = h.plan.inner_development, /distinct/],
  ['short purge', h => h.plan.purgeMs = 1, /purge/],
  ['overlapping windows', h => h.plan.train.endMs = 3 * day, /purge/],
  ['expired seal', h => h.plan.sealedFromMs--, /window|lineage/],
  ['seal advanced past source', h => h.plan.sealedFromMs++, /lineage/],
  ['coverage drift', h => h.rows.get('snapshot:train').coverageTo = iso(3 * day), /coverage/],
  ['missing lineage', h => delete h.rows.get('snapshot:train').lineage, /lineage/],
  ['wrong parent', h => {
    const row = h.rows.get('snapshot:train');
    row.lineage = JSON.stringify({ ...JSON.parse(row.lineage), parent: 'other' });
  }, /Different view sources/],
  ['unregistered parent', h => h.rows.delete('source'), /parent coverage/],
  ['parent hash drift', h => h.rows.get('source').hash = 'd'.repeat(64), /does not bind/],
  ['incomplete parent', h => h.rows.get('source').coverageTo = iso(4 * day - 1), /parent coverage/],
  ['registered hash drift', h => h.rows.get('snapshot:train').hash = 'b'.repeat(64), /does not bind/],
  ['changed local bytes', h => writeFile(h.viewPath('train'), '{}'), /view validation/],
  ['swapped split', h => h.view('train', v => v.split = 'inner_development'), /view validation/],
  ['different feature', h => h.view('train', v => v.feature = 'other'), /view validation/],
  ['future feature', h => h.view('train', v => v.rows[0].availableMs = 2 * day), /view validation/],
  ['mismatched development horizon', h => h.view('inner_development', v => {
    for (const row of v.rows) row.realizedMs--;
  }), /view validation/],
  ['no contiguous training transitions', h => h.view('train', v => {
    v.rows[1].decisionMs++;
    v.rows[1].realizedMs++;
  }), /view validation/],
  ['overlapping returns', h => h.view('train', v => v.rows[0].realizedMs += 6), /view validation/],
  ['sealed outcome', h => h.view('inner_development', v => v.rows[1].realizedMs = 4 * day), /view validation/],
  ['extra field', h => h.view('train', v => v.rows[0].extra = 1), /view validation/],
  ['foreign hypothesis', h => h.rows.set(h.plan.hypothesisId, { hypothesisId: h.plan.hypothesisId,
    studyRef: 'other' }), /does not bind/],
]) {
  test('no writes on ' + name, async t => {
    const h = await harness(t);
    await change(h);
    await h.save();
    await assert.rejects(h.run(), reason);
    assert.deepEqual(h.actions, []);
  });
}

test('standalone supervised learning permits gaps without any RL transitions', async t => {
  const h = await harness(t);
  h.plan.trainingStages = ['supervised_return'];
  h.plan.methods = 'Learn returns';
  await h.view('train', v => {
    v.rows[1].decisionMs++;
    v.rows[1].realizedMs++;
  });
  await h.save();
  const receipt = await h.run();
  assert.deepEqual(JSON.parse(h.rows.get(receipt.planVersionId).dependencies).trainingStages, h.plan.trainingStages);
});

test('Planning permits a revised protocol under a fresh identity while preserving the first plan', async t => {
  const h = await harness(t);
  const v1 = await h.run();
  const first = structuredClone(h.rows.get(v1.planVersionId));
  h.plan.validationProtocol = 'Add an unguided control with the same budget.';
  await h.save();
  await assert.rejects(h.run(), /does not bind/);
  h.plan.methods = 'Standalone offline DQN';
  h.plan.trainingStages = ['offline_dqn'];
  h.plan.version = '2';
  h.plan.planVersionId = 'plan:example:v2';
  await h.save();
  await assert.rejects(h.run(), /Inconsistent proposal state/);
  h.rows.get(h.plan.studyId).state = 'Planning';
  const v2 = await h.run();
  assert.notEqual(v2.planDigest, v1.planDigest);
  assert.equal(h.rows.get(v2.planVersionId).methods, h.plan.methods);
  assert.deepEqual(JSON.parse(h.rows.get(v2.planVersionId).dependencies).trainingStages, h.plan.trainingStages);
  assert.equal(h.rows.get(h.plan.hypothesisId).method, 'model_training');
  assert.equal(h.rows.get(v2.planVersionId).validationProtocol, h.plan.validationProtocol);
  assert.deepEqual(h.rows.get(v1.planVersionId), first);
  assert.deepEqual(h.actions, [...sequence, 'SubmitResearchPlan']);
});

test('rejects drift in persisted fields even when the local plan stays frozen', async t => {
  const h = await harness(t);
  await h.run();
  for (const [id, field] of [[h.plan.studyId, 'owner'], [h.plan.hypothesisId, 'studyRef'],
    [h.plan.planVersionId, 'codeDigest'], [h.plan.planVersionId, 'dependencies']]) {
    const row = h.rows.get(id);
    const before = row[field];
    row[field] = 'different';
    await assert.rejects(h.run(), /does not bind/);
    row[field] = before;
  }
  assert.deepEqual(h.actions, sequence);
});

test('a new training recipe can revise a historical Evolve study without changing its hypothesis', async t => {
  const h = await harness(t);
  const first = await h.run();
  const hypothesis = h.rows.get(h.plan.hypothesisId);
  assert.equal(hypothesis.method, 'model_training');
  hypothesis.method = 'Evolve';
  const previous = h.rows.get(first.planVersionId);
  const dependencies = JSON.parse(previous.dependencies);
  delete dependencies.trainingStages;
  previous.dependencies = JSON.stringify({ ...dependencies, modelKind: 'dlrl_dqn_v1' });
  previous.approvalState = 'revision_requested';
  const history = structuredClone([hypothesis, previous]);
  h.rows.get(h.plan.studyId).state = 'Planning';
  Object.assign(h.plan, { version: '2', planVersionId: 'plan:example:v2',
    methods: 'Standalone supervised return', trainingStages: ['supervised_return'] });
  await h.save();
  const second = await h.run();
  assert.deepEqual(JSON.parse(h.rows.get(second.planVersionId).dependencies).trainingStages, h.plan.trainingStages);
  assert.deepEqual(await h.run(), second);
  assert.equal((await zeroFitTraining(h.client, h.file)).planDigest, second.planDigest);
  assert.deepEqual([h.rows.get(h.plan.hypothesisId), h.rows.get(first.planVersionId)], history);
  hypothesis.method = 'unrelated';
  await assert.rejects(h.run(), /Hypothesis does not bind/);
  await assert.rejects(zeroFitTraining(h.client, h.file), /Hypothesis does not bind/);
  assert.deepEqual(h.actions, [...sequence, 'SubmitResearchPlan']);
});
