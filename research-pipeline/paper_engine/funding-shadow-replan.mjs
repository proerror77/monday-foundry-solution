// Called under the existing funding-slots lock, after the screening graph finishes.
// The only proposed edit is a shadow exclusion. Costs, notes and capital stay source-owned.
import { createHash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';

const MANDATE = 'gov:mandate:gcp-funding-arb-shadow-v2';
const SCORER = 'gcp-monday-funding-scorer';
const WINDOW_MS = 420_000; // Same freshness limit as the funding scanner.
const digest = value => createHash('sha256').update(JSON.stringify(value)).digest('hex');
const round = n => Number(n.toFixed(4));
const scope = { organization: 'monday', ontology: 'MondayV3' };
const ref = id => ({ type: 'Opportunity', id });

function matches(sample, p) {
  return p?.opportunityId === sample.opportunityId && p.evidenceDigest === sample.evidenceDigest
    && p.knownAt === sample.knownAt && p.mandateRef === MANDATE && p.programRef === sample.identity[1]
    && p.opportunityFamily === 'funding_arb' && p.executable === false
    && p.riskState === 'bounded' && p.rejectionReason === 'none'
    && p.estimatedEdgeBps === sample.estimatedEdgeBps && p.estimatedCostBps === sample.estimatedCostBps
    && p.costCoverage === 'complete' && p.costBreakdown?.coverage === 'complete'
    && p.costBreakdown.totalCostBps === p.estimatedCostBps && p.principal?.assetId === 'USDT'
    && Number.isFinite(Number(p.principal.amount)) && Number(p.principal.amount) > 0;
}

// Flat fields in Foundry canonical order. Bind the exact scorer request without reimplementing it.
function inputDigest({ opportunityId, estimatedEdgeBps, estimatedCostBps }, extraSlippageBps) {
  return digest({ costMultiplier: 1.5, estimatedCostBps, estimatedEdgeBps, extraSlippageBps,
    legCount: 2, opportunityId, pausedCorridorCount: 0 });
}

function joined({ sample: s, receipt, workflow }, slip, now) {
  const start = Date.parse(s.knownAt);
  const at = Date.parse(receipt?.completedAt);
  const score = receipt?.result;
  return start <= at && at <= now && now - start < WINDOW_MS
    && /^src:opp:funding-arb:slot-0[123]$/.test(s.opportunityId)
    && /^[a-f0-9]{64}$/.test(s.evidenceDigest) && s.identity?.[0] === MANDATE && digest(s.identity) === s.path
    && s.identity[3]?.[0] === 'buy' && s.identity[3][1] && s.identity[4]?.[0] === 'sell' && s.identity[4][1]
    && s.riskState === 'bounded'
    && workflow?.state === 'completed' && workflow.runId && workflow.opportunityId === s.opportunityId
    && workflow.evidenceDigest === s.evidenceDigest && /^auto-screen-[1-9]\d*-/.test(workflow.requestId)
    && workflow.requestId.split('-').at(-1) === s.evidenceDigest && receipt.id && receipt.status === 'succeeded'
    && receipt.ontology === scope.ontology && receipt.inputDigest === inputDigest(s, slip)
    && receipt.idempotencyKey === 'auto-score-v2-' + s.evidenceDigest
    && score?.scorerVersion === 'monday-funding-scorer-v1.0.0' && score.executable === false
    && score.opportunityId === s.opportunityId && Number.isFinite(s.estimatedEdgeBps)
    && Number.isFinite(s.estimatedCostBps) && s.estimatedCostBps >= 0
    && Number.isFinite(score.baseNetBps) && Number.isFinite(score.stressedNetBps);
}

function eligible(row, slip, now) {
  const { sample: s, live, triage } = row;
  return joined(row, slip, now) && matches(s, live) && row.receipt.result.baseNetBps > 0
    && triage?.opportunityId === s.opportunityId && triage.valid === true && triage.executable === false
    && triage.legCount === 2 && triage.costCoverage === 'complete' && triage.openReviewCount === 0
    && triage.pausedCorridorCount === 0 && triage.recommendedDisposition === 'shadow_candidate';
}

// One decision per scan. Compare the worst reversal with eligible alternatives on equal reference capital.
// Half size halves modeled exposure. It does not improve the scorer's per-unit friction assumption.
export function planFundingReview(rows, slip, now) {
  if (!Number.isFinite(slip) || slip < 0) return null;
  const ranked = rows.filter(row => eligible(row, slip, now))
    .sort((a, b) => a.receipt.result.stressedNetBps - b.receipt.result.stressedNetBps
      || a.sample.path.localeCompare(b.sample.path));
  const first = ranked[0];
  if (!first || first.receipt.result.stressedNetBps > 0) return null;
  const amount = Number(first.live.principal.amount);
  const other = ranked.findLast(r => r.receipt.result.stressedNetBps > 0
    && r.sample.knownAt === first.sample.knownAt && r.sample.identity[1] === first.sample.identity[1]
    && r.sample.path !== first.sample.path && r.sample.opportunityId !== first.sample.opportunityId
    && Number(r.live.principal.amount) === amount);
  const evidence = ({ sample, receipt, workflow }) => ({
    id: sample.opportunityId, path: sample.path, evidence: sample.evidenceDigest,
    invocation: receipt.id, workflow: workflow.runId, instrument: sample.identity[2],
    long: sample.identity[3][1], short: sample.identity[4][1],
  });
  function option(choice, row, size) {
    const score = row.receipt.result;
    return { choice, size, baselineUsdt: round(size * score.baseNetBps / 10_000),
      stressedUsdt: round(size * score.stressedNetBps / 10_000) };
  }
  return {
    knownAt: first.sample.knownAt, costMultiplier: 1.5, extraSlippageBps: slip,
    target: evidence(first), alternative: other ? evidence(other) : null,
    options: [option('keep', first, amount), option('halve', first, amount / 2),
      ...(other ? [option('switch', other, amount)] : []), option('skip', first, 0)],
    selected: other ? 'switch' : 'skip',
  };
}

export function fundingClient(baseUrl, token) {
  const base = new URL('/ontology/', baseUrl);
  const signal = AbortSignal.timeout(12_000); // Bound the whole review under the scanner lock.
  if (base.protocol !== 'https:' && !['localhost', '127.0.0.1', '[::1]'].includes(base.hostname)) {
    throw new Error('Funding review requires a trusted transport');
  }
  return async (path, body) => {
    const response = await fetch(new URL(path, base), {
      method: body ? 'POST' : 'GET', redirect: 'error', signal,
      headers: { authorization: 'Bearer ' + token, 'content-type': 'application/json' },
      ...(body && { body: JSON.stringify(body) }),
    });
    if (!response.ok) throw new Error('Funding review ' + path.split('/')[0] + ' HTTP ' + response.status);
    return response.json();
  };
}

function check(ok, message) {
  if (!ok) throw new Error('Funding review: ' + message);
}

async function readOne(request, type, where) {
  const page = await request('query', { ...scope, query: { type, where, limit: 2 } });
  check(page.items.length === 1 && !page.cursor, 'ambiguous ' + type);
  return page.items[0].properties;
}

async function checkMandate(request, plan, readMandate) {
  const disk = readMandate();
  const m = await readOne(request, 'TradingMandate', { mandateId: MANDATE });
  check(disk.mandateId === MANDATE && disk.observedState === 'active'
    && disk.hardRiskEnvelope?.allowLiveExecution === false
    && disk.hardRiskEnvelope.maxSlippageBps === plan.extraSlippageBps
    && m.state === 'ShadowProbing' && m.environment === 'shadow' && m.desiredState === 'active'
    && m.observedState === 'active' && m.syncDriftStatus === 'in_sync'
    && m.computeEndpointResourceId === SCORER, 'shadow mandate changed');
}

function disposition(request, id, scenarioId) {
  return request('functions', { ...scope, function: 'ValidateFundingArbTriage',
    input: { opportunity: ref(id) }, ...(scenarioId && { scenarioId }) });
}

async function readRows(request, rows) {
  return Promise.all(rows.map(async row => {
    const id = row.sample.opportunityId;
    const live = await readOne(request, 'Opportunity', { opportunityId: id });
    const triage = await disposition(request, id);
    return { ...row, live, triage };
  }));
}

async function stageFundingReview({ request, reviewer, rows, slip, readMandate, resumeId }) {
  const plan = planFundingReview(rows, slip, Date.now());
  if (!plan) return { state: 'no_replan' };
  check(/^[a-f0-9]{64}$/.test(reviewer), 'missing independent reviewer');
  const key = 'funding-shadow-' + digest(plan);
  const opportunity = ref(plan.target.id);
  const name = 'Funding shadow | ' + plan.target.id + ' | ' + plan.selected + ' | ' + plan.knownAt;
  const description = 'Shadow only. Exclude the stressed path. Switch means review another candidate, never move capital. ' +
    '24h USDT estimates at constant unit costs.\n' + JSON.stringify(plan);
  const action = (action, input, scenarioId) => request('actions', {
    ...scope, action, input, requestId: key + '-' + action, ...(scenarioId && { scenarioId }),
  });
  await checkMandate(request, plan, readMandate);
  const scenario = resumeId ? await readOne(request, 'OntologyScenario', { id: resumeId }) : await request('scenarios', {
    requestId: key, name, description, organizationId: scope.organization, ontology: scope.ontology,
    kind: 'persisted', ttlSeconds: WINDOW_MS / 1000,
  });
  const { id } = scenario;
  check(scenario.state === 'open' && scenario.description === description, 'unexpected scenario');
  if (resumeId) check(id === resumeId && scenario.reviewStatus === 'approved', 'approval required');
  const inspect = () => request('scenarios/' + id + '?ontology=MondayV3');
  if (!resumeId && scenario.revision === 1) {
    await action('RecordOpportunityTriage', {
      opportunity, riskState: 'rejected', rejectionReason: 'cost_exceeds_edge',
    }, id);
  }
  const diff = await inspect();
  const edit = diff.objects[0];
  const source = rows.find(row => row.sample.opportunityId === opportunity.id);
  check(diff.id === id && diff.state === 'open' && !diff.conflicts && diff.links.length === 0
    && diff.objects.length === 1 && isDeepStrictEqual(edit.ref, opportunity)
    && matches(source.sample, edit.before) && edit.after?.executable === false
    && isDeepStrictEqual(edit.after, { ...edit.before, riskState: 'rejected', rejectionReason: 'cost_exceeds_edge' })
    && edit.editedFields.every(k => ['riskState', 'rejectionReason', 'executable'].includes(k)),
  'unexpected overlay or conflict');
  // Read the same downstream Function in both views before requesting approval.
  const simulated = await disposition(request, opportunity.id, id);
  check(simulated.valid && simulated.executable === false && simulated.opportunityId === opportunity.id
    && simulated.recommendedDisposition === 'reject_cost_exceeds_edge', 'scenario had no downstream effect');
  const summary = { id, target: opportunity.id, selected: plan.selected, alternative: plan.alternative?.id,
    before: source.triage.recommendedDisposition, proposed: simulated.recommendedDisposition,
    workflowRunId: plan.target.workflow, invocationId: plan.target.invocation };
  const submit = diff.review.reviewers.length === 0;
  check(!resumeId || !submit, 'reviewer missing');
  const expectedRevision = diff.revision + Number(submit);
  if (submit) {
    await action('SubmitScenarioReview', { id, revision: diff.revision, reviewers: [reviewer] });
  }
  const current = await readOne(request, 'OntologyScenario', { id });
  const reviewed = await inspect();
  check(current.revision === expectedRevision && current.state === 'open' && current.syncConflict === false
    && current.description === description && reviewed.revision === current.revision && !reviewed.conflicts
    && isDeepStrictEqual(reviewed.objects, diff.objects) && reviewed.links.length === 0
    && isDeepStrictEqual(reviewed.review.reviewers, [reviewer]), 'unexpected review revision');
  if (!resumeId) {
    check(['in-review', 'approved', 'rejected'].includes(current.reviewStatus), 'unexpected review state');
    return { ...summary, revision: current.revision, state: current.reviewStatus };
  }
  // Timer scans only propose. The same locked controller can consume an explicit, independent vote.
  check(current.reviewStatus === 'approved' && current.revision === scenario.revision, 'approval changed');
  await checkMandate(request, plan, readMandate);
  const refreshed = await readRows(request, rows);
  check(isDeepStrictEqual(planFundingReview(refreshed, slip, Date.now()), plan), 'snapshot changed');
  await action('ApplyOpportunityTriageScenario', { opportunity, scenarioId: id, revision: current.revision });
  const live = await readOne(request, 'Opportunity', { opportunityId: opportunity.id });
  const merged = await readOne(request, 'OntologyScenario', { id });
  check(merged.state === 'merged' && live.evidenceDigest === plan.target.evidence && live.executable === false
    && live.riskState === 'rejected' && live.rejectionReason === 'cost_exceeds_edge', 'merge readback failed');
  const after = await disposition(request, opportunity.id);
  check(after.valid && after.executable === false && after.opportunityId === opportunity.id
    && after.recommendedDisposition === simulated.recommendedDisposition, 'downstream readback failed');
  return { ...summary, state: 'merged', after: after.recommendedDisposition, revision: merged.revision };
}

// Reuse the controller's durable pending receipts. A retry must not rescore or create a second workflow.
export async function reviewFundingScan({ request, top, pending, workflows, scores = [], readMandate, reviewer,
  savedReview, resumeId }) {
  if (resumeId) {
    check(savedReview?.id === resumeId, 'not the pending review');
    workflows = savedReview.workflows;
  }
  const slip = readMandate().hardRiskEnvelope?.maxSlippageBps;
  const inputs = top.filter(s => s.riskState === 'bounded').map(sample => {
    const receipt = pending.find(p => p.opportunityId === sample.opportunityId
      && p.sample.evidenceDigest === sample.evidenceDigest && p.sample.path === sample.path);
    const workflow = workflows.find(w => w.opportunityId === sample.opportunityId && w.evidenceDigest === sample.evidenceDigest);
    return { sample, workflow, invocationId: receipt?.invocationId };
  });
  if (!inputs.length || inputs.some(r => !r.invocationId || r.workflow?.state !== 'completed')) {
    return { state: 'incomplete_screening' };
  }
  // A fresh scan without a reversal needs no extra network round trips.
  if (!resumeId && inputs.every(i => scores.some(s => s.invocationId === i.invocationId
      && s.opportunityId === i.sample.opportunityId && Number.isFinite(s.stressedNetBps) && s.stressedNetBps > 0))) return { state: 'no_reversal' };
  const scored = await Promise.all(inputs.map(async ({ sample, workflow, invocationId }) => {
    const invocation = await request('services/get_compute_invocation', {
      _organization: scope.organization, _ontology: scope.ontology, invocationId,
    });
    check(invocation?.id === invocationId, 'missing scorer receipt');
    return { sample, workflow, receipt: invocation };
  }));
  check(scored.every(row => joined(row, slip, Date.now())), 'invalid screening or compute receipt');
  if (!scored.some(r => r.receipt.result.baseNetBps > 0 && r.receipt.result.stressedNetBps <= 0)) {
    return { state: 'no_reversal' };
  }
  const registry = await request('services/list_compute_endpoints', {
    _organization: scope.organization, _ontology: scope.ontology, name: SCORER, status: 'active',
  });
  const endpoints = registry.items.filter(e => e.name === SCORER && e.version === '1.0.0' && e.status === 'active');
  check(endpoints.length === 1 && endpoints[0].id && scored.every(r => r.receipt.endpointId === endpoints[0].id),
    'wrong compute endpoint');
  const rows = await readRows(request, scored);
  return stageFundingReview({ request, reviewer, rows, slip, readMandate, resumeId });
}
