import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { promisify } from 'node:util';
import { fileURLToPath } from 'node:url';

const gate = fileURLToPath(new URL('../research-pipeline/foundry_pre_run_gate.mjs', import.meta.url));
const execute = promisify(execFile);
const digest = bytes => createHash('sha256').update(bytes).digest('hex');

async function harness(t) {
  const dir = await mkdtemp(join(tmpdir(), 'monday-admission-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  const config = join(dir, 'config.json');
  const artifact = join(dir, 'zero-fit.json');
  const baseline = '{"n_trades":2,"mean_bps":-1}';
  const dataHash = 'a'.repeat(64);
  const study = 'study:test-admission';
  const plan = 'plan:test-admission:v1';
  const dataset = 'dataset-version:test';
  const evidence = 'evidence:test-zero-fit';
  const report = 'report:test-zero-fit';
  const settings = {
    study_id: 'test-admission',
    dataset: { sha256: dataHash },
    universe: { directive_refs: ['directive:one'] },
    directive_compliance_rationale: 'Fix the fee policy for both arms.',
    governance: { dataset_version_id: dataset, zero_fit_evidence_id: evidence },
  };
  await writeFile(config, JSON.stringify(settings));
  await writeFile(artifact, baseline);
  const researchToken = join(dir, 'research');
  const infraToken = join(dir, 'infrastructure');
  await writeFile(researchToken, 'test-research');
  const rows = new Map([
    [study, { studyId: study, state: 'Proposed', title: settings.study_id, problem: settings.study_id,
      owner: 'research-agent', budgetRef: 'budget:colab-q1-2026-q4' }],
    ['hyp:test-admission', { hypothesisId: 'hyp:test-admission', title: settings.study_id, studyRef: study,
      statement: settings.study_id, method: 'pipeline_worker.py' }],
    [dataset, { hash: dataHash }],
    [evidence, { studyRef: study, kind: 'zero_fit_pre_compute_baseline', digest: digest(baseline), reportRef: report }],
    [report, { datasetVersionRef: dataset, method: 'zero_fit', markings: [] }],
  ]);
  const actions = [];
  const queries = [];
  let newDirective = false;
  let startFails = false;
  const server = createServer(async (req, res) => {
    const bytes = [];
    for await (const chunk of req) bytes.push(chunk);
    const body = JSON.parse(Buffer.concat(bytes));
    if (body.action) {
      actions.push([body.action, req.headers.authorization]);
      if (body.action === 'StartStudyPlanning') rows.get(study).state = 'Planning';
      if (body.action === 'SubmitResearchPlan') {
        rows.set(body.input.planVersionId, { ...body.input, studyRef: study, approvalState: 'proposed' });
        rows.get(study).state = 'AwaitingPlanApproval';
      }
      if (body.action === 'RequestComputeLease') {
        const { leaseId, study, budget, ...props } = body.input;
        rows.set(leaseId, { ...props, studyRef: study.id, budgetRef: budget.id, state: 'Requested' });
      }
      if (body.action === 'ReserveComputeBudget') rows.get(body.input.lease.id).state = 'BudgetReserved';
      if (body.action === 'StartComputeAllocation' && startFails) res.statusCode = 409;
      res.end(JSON.stringify({}));
      return;
    }
    const { type, where, cursor, filter, from } = body.query;
    queries.push(body.query);
    if (type === 'LearningDirective') {
      if (filter?.predicates?.length !== 2) {
        res.statusCode = 400;
        res.end(JSON.stringify({ error: 'Missing marking filter' }));
        return;
      }
      const directive = id => ({ ref: { id }, properties: { directiveId: id, status: 'active', markings: [] } });
      const page = cursor
        ? { items: newDirective ? [directive('directive:new')] : [] }
        : { items: [directive('directive:one')], cursor: 'second' };
      res.end(JSON.stringify(page));
      return;
    }
    if (from?.link === 'planVersions') {
      const items = [...rows].filter(([id]) => id.startsWith('plan:'))
        .map(([id, properties]) => ({ ref: { type, id }, properties }));
      res.end(JSON.stringify({ items }));
      return;
    }
    if ('id' in where) {
      res.statusCode = 400;
      res.end(JSON.stringify({ error: 'Use the Ontology type primary key' }));
      return;
    }
    const id = Object.values(where)[0];
    const props = rows.get(id);
    res.end(JSON.stringify({ items: props ? [{ ref: { type, id }, properties: props }] : [] }));
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise(resolve => server.close(resolve)));
  const run = (...args) => execute(process.execPath, [gate, ...args], { env: {
    ...process.env,
    FOUNDRY_URL: 'http://127.0.0.1:' + server.address().port,
    FOUNDRY_RESEARCH_TOKEN_FILE: researchToken,
    FOUNDRY_TOKEN_FILE: join(dir, 'missing-operator-token'),
    FOUNDRY_INFRA_TOKEN_FILE: infraToken,
  } });
  async function approve() {
    const { stdout } = await run('propose', config);
    const proposal = JSON.parse(stdout);
    assert.equal(proposal.state, 'proposed');
    await writeFile(infraToken, 'test-infrastructure');
    rows.get(study).state = 'Executing';
    Object.assign(rows.get(plan), { approvalState: 'approved', approvedBy: 'operator' });
  }
  async function authorizeLease() {
    const { stdout } = await run('request', config, artifact);
    const { leaseId } = JSON.parse(stdout);
    rows.get(leaseId).state = 'Authorized';
    return leaseId;
  }
  return {
    dir, config, artifact, rows, plan, study, report, actions, queries, run, approve, authorizeLease,
    addDirective: () => { newDirective = true; },
    failStart: () => { startFails = true; },
  };
}

test('proposal uses only the research principal and does not record evidence or approve', async t => {
  const h = await harness(t);
  await h.run('propose', h.config);
  assert.deepEqual(h.actions, [
    ['StartStudyPlanning', 'Bearer test-research'],
    ['SubmitResearchPlan', 'Bearer test-research'],
  ]);
  await assert.rejects(h.run('request', h.config, h.artifact), /Independent approval required/);
  assert.equal(h.actions.length, 2);
});

test('a revised plan reuses the original Study and Hypothesis in Planning', async t => {
  const h = await harness(t);
  await h.run('propose', h.config);
  const config = JSON.parse(await readFile(h.config));
  config.governance.plan_version = 2;
  await writeFile(h.config, JSON.stringify(config));
  h.rows.get(h.study).state = 'Planning';
  const { stdout } = await h.run('propose', h.config);
  assert.equal(JSON.parse(stdout).planVersionId, 'plan:test-admission:v2');
  assert.equal(h.rows.get(h.plan).version, '1');
  assert.deepEqual(h.actions.map(([action]) => action), ['StartStudyPlanning', 'SubmitResearchPlan', 'SubmitResearchPlan']);
});

test('approved inputs are staged and admitted to the ordinary lease lifecycle', async t => {
  const h = await harness(t);
  await h.approve();
  const leaseId = await h.authorizeLease();
  await h.run('acquire', h.config, h.dir, h.artifact, leaseId);
  const receipt = JSON.parse(await readFile(join(h.dir, 'foundry_gate_receipt.json'), 'utf8'));
  assert.equal(receipt.mode, 'lease-authorized');
  assert.equal(receipt.codeDigest, h.rows.get(h.plan).codeDigest);
  assert.equal(receipt.zeroFitReportId, h.report);
  assert.deepEqual(receipt.addressedDirectives, ['directive:one']);
  assert.deepEqual(await readFile(join(h.dir, 'inputs/config.json')), await readFile(h.config));
  assert.match(await readFile(join(h.dir, 'prereg.txt'), 'utf8'), /lib\/stats_gates\.py/);
  assert.deepEqual(h.actions.slice(2), [
    ['RequestComputeLease', 'Bearer test-research'],
    ['ReserveComputeBudget', 'Bearer test-infrastructure'],
    ['StartComputeAllocation', 'Bearer test-infrastructure'],
  ]);
});

for (const [name, change, error] of [
  ['edited settings', h => writeFile(h.config, '{}'), /Invalid study_id/],
  ['superseded plan version', h => { h.rows.set('plan:test-admission:v2', { version: '2' }); }, /newer research plan/],
  ['changed approved digest', h => { h.rows.get(h.plan).codeDigest = 'b'.repeat(64); }, /does not bind these inputs/],
  ['changed baseline bytes', h => writeFile(h.artifact, 'different bytes'), /Zero-fit evidence does not bind/],
  ['marked baseline report', h => { h.rows.get(h.report).markings = ['FOLD_VALIDATION']; }, /unmarked baseline/],
  ['new directive on the second page', h => h.addDirective(), /active learning directive is missing/],
]) {
  test(`rejects ${name} before requesting compute`, async t => {
    const h = await harness(t);
    await h.approve();
    await change(h);
    await assert.rejects(h.run('request', h.config, h.artifact), error);
    assert.equal(h.actions.length, 2);
  });
}

test('acquire rejects a lease authorized under different inputs', async t => {
  const h = await harness(t);
  await h.approve();
  const leaseId = await h.authorizeLease();
  h.rows.get(leaseId).requestId = 'wrong-binding';
  await assert.rejects(h.run('acquire', h.config, h.dir, h.artifact, leaseId), /authorized lease for this exact plan/);
  assert.equal(h.actions.at(-1)[0], 'RequestComputeLease');
});

test('a failed allocation transition retains the reserved lease identity for cleanup', async t => {
  const h = await harness(t);
  await h.approve();
  const leaseId = await h.authorizeLease();
  h.failStart();
  await assert.rejects(h.run('acquire', h.config, h.dir, h.artifact, leaseId));
  const path = join(h.dir, 'foundry_gate_receipt.json');
  const receipt = JSON.parse(await readFile(path, 'utf8'));
  assert.equal(receipt.mode, 'lease-reserved');
  assert.equal(receipt.leaseId, leaseId);
  await h.run('release', path, '', '1');
  assert.deepEqual(h.actions.at(-1), ['FailComputeLease', 'Bearer test-infrastructure']);
});
