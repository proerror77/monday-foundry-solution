import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { planFundingReview, reviewFundingScan } from '../research-pipeline/paper_engine/funding-shadow-replan.mjs';

const sha = data => createHash('sha256').update(JSON.stringify(data)).digest('hex');
const now = Date.now();
const knownAt = new Date(now - 30_000).toISOString();
const mandateId = 'gov:mandate:gcp-funding-arb-shadow-v2';
const reviewer = 'b'.repeat(64);

function candidate(index, edge = 30, cost = 20) {
  const opportunityId = 'src:opp:funding-arb:slot-0' + index;
  const identity = [mandateId, 'funding', 'asset', ['buy', 'long' + index], ['sell', 'short']];
  const evidenceDigest = sha([identity, knownAt]);
  const sample = { opportunityId, knownAt, identity, path: sha(identity), evidenceDigest,
    estimatedEdgeBps: edge, estimatedCostBps: cost, riskState: 'bounded' };
  const live = { ...sample, title: 'Candidate ' + index, mandateRef: mandateId, programRef: 'funding',
    opportunityFamily: 'funding_arb', rejectionReason: 'none', executable: false, costCoverage: 'complete',
    costBreakdown: { coverage: 'complete', totalCostBps: cost }, principal: { assetId: 'USDT', amount: '500' } };
  const result = { opportunityId, baseNetBps: edge - cost, stressedNetBps: edge - 1.5 * cost - 5,
    executable: false, scorerVersion: 'monday-funding-scorer-v1.0.0' };
  const receipt = { id: randomUUID(), status: 'succeeded', completedAt: knownAt, result,
    ontology: 'MondayV3', endpointId: 'scorer', inputDigest: sha({ costMultiplier: 1.5, estimatedCostBps: cost,
      estimatedEdgeBps: edge, extraSlippageBps: 5, legCount: 2, opportunityId, pausedCorridorCount: 0 }),
    idempotencyKey: 'auto-score-v2-' + evidenceDigest };
  const workflow = { runId: randomUUID(), opportunityId, state: 'completed', evidenceDigest,
    requestId: 'auto-screen-1-' + evidenceDigest };
  const triage = { valid: true, opportunityId, recommendedDisposition: 'shadow_candidate', executable: false,
    legCount: 2, openReviewCount: 0, pausedCorridorCount: 0, costCoverage: 'complete' };
  return { sample, live, receipt, workflow, triage };
}

test('a profitable baseline that fails stress is replaced by the best feasible shadow candidate', () => {
  const source = candidate(1);
  const other = candidate(2, 60);
  const best = candidate(3, 80);
  const plan = planFundingReview([other, source, best], 5, now);
  assert.equal(plan.target.id, source.sample.opportunityId);
  assert.deepEqual(plan.options.map(o => [o.choice, o.stressedUsdt]),
    [['keep', -0.25], ['halve', -0.125], ['switch', 2.25], ['skip', 0]]);
  assert.equal(plan.selected, 'switch');
  assert.equal(plan.alternative.id, best.sample.opportunityId);
  assert.deepEqual(planFundingReview([best, source, other], 5, now), plan);
  assert.equal(planFundingReview([source], 5, now).selected, 'skip');
  assert.equal(planFundingReview([other], 5, now), null);
  assert.equal(planFundingReview([candidate(1, 35)], 5, now).selected, 'skip');
});

test('slot rotation, incomplete evidence, wrong receipt and stale inputs cannot drive a decision', () => {
  for (const mutate of [
    x => { x.live.evidenceDigest = sha('rotated'); },
    x => { x.live.executable = true; },
    x => { x.live.mandateRef = 'live'; },
    x => { x.live.costCoverage = 'partial'; },
    x => { x.sample.identity[3][1] = 'changed'; },
    x => { x.workflow.state = 'failed'; },
    x => { x.workflow.evidenceDigest = sha('previous'); },
    x => { x.receipt.idempotencyKey = 'wrong'; },
    x => { x.receipt.inputDigest = sha('another input'); },
    x => { x.receipt.result.executable = true; },
    x => { x.triage.pausedCorridorCount = 1; },
  ]) {
    const row = candidate(1);
    mutate(row);
    assert.equal(planFundingReview([row], 5, now), null, String(mutate));
  }
  assert.equal(planFundingReview([candidate(1)], 5, now + 420_000), null);
  assert.equal(planFundingReview([candidate(1)], 5, now - 60_000), null);
  const alternative = candidate(2, 75);
  alternative.triage.openReviewCount = 1;
  assert.equal(planFundingReview([candidate(1), alternative], 5, now).selected, 'skip');
});

test('the controller skips incomplete joins and never invokes a second scorer', async () => {
  const { sample, workflow, receipt } = candidate(1);
  const pending = [{ opportunityId: sample.opportunityId, invocationId: receipt.id, sample }];
  const scan = { top: [sample], workflows: [workflow], pending, reviewer,
    readMandate: () => ({ hardRiskEnvelope: { maxSlippageBps: 5 } }),
    request: async path => assert.fail('unexpected request ' + path) };
  for (const override of [
    { pending: [] }, { workflows: [{ ...workflow, state: 'failed' }] },
    { workflows: [{ ...workflow, evidenceDigest: sha('previous') }] },
    { pending: [{ ...pending[0], sample: { ...sample, path: sha('another path') } }] },
  ]) assert.equal((await reviewFundingScan({ ...scan, ...override })).state, 'incomplete_screening');
  const scores = [{ ...pending[0], stressedNetBps: 12 }];
  assert.equal((await reviewFundingScan({ ...scan, scores })).state, 'no_reversal');
  await assert.rejects(reviewFundingScan({ ...scan, request: async () => ({ ...receipt, id: randomUUID() }) }),
    /missing scorer receipt/);
  await assert.rejects(reviewFundingScan({ ...scan, resumeId: randomUUID() }), /not the pending review/);
  for (const bad of [{ status: 'failed', result: null }, { inputDigest: sha('wrong') },
    { result: { ...receipt.result, opportunityId: 'other' } }]) {
    await assert.rejects(reviewFundingScan({ ...scan, request: async () => ({ ...receipt, ...bad }) }),
      /invalid screening or compute receipt/);
  }
  await assert.rejects(reviewFundingScan({ ...scan, request: async path => {
    if (path === 'services/get_compute_invocation') return receipt;
    if (path === 'services/list_compute_endpoints') return { items: [
      { id: 'unrelated', status: 'active', version: '1.0.0', name: 'gcp-monday-funding-scorer' },
    ] };
    assert.fail('unexpected request ' + path);
  } }), /wrong compute endpoint/);
});

test('the receipt controls the transition even when the scoring formula changes', () => {
  const row = candidate(1, 80);
  assert.equal(planFundingReview([row], 5, now), null);
  row.receipt.result.stressedNetBps = -2;
  const plan = planFundingReview([row], 5, now);
  assert.equal(plan.target.invocation, row.receipt.id);
  assert.equal(plan.target.workflow, row.workflow.runId);
  assert.equal(plan.selected, 'skip');
  assert.equal(planFundingReview([row], 6, now), null);
});
