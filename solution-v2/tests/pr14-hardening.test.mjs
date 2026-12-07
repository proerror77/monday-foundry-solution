// Comprehensive PR #14 CodeRabbit pre-cutover hardening regression suite (Findings #1–#28).
// Every test fails without its corresponding fix, including real Python 3 execution of the
// staged Colab setup wrapper and job-ID-aware launcher protocol.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { compileMachineryExecution } from '@mdn-foundry/engine/packages/ontology/process-definition.js';
import { parseColabComputeArgs, runColabComputeCli } from '../../scripts/colab-compute.mjs';
import { guards, queries, register } from '../implementation.mjs';
import {
  createColabComputeAdapter, parseStatusOutput, sha256Hex,
} from '../integrations/colab-compute.mjs';
import { colabRows, normalizeColabHardware, normalizeColabShape, parseSessions } from '../integrations/colab.mjs';
import { document } from '../ontology/index.mjs';
import { CAPABILITIES } from '../resources/catalogue.mjs';

const model = new Ontology(document);
const roles = JSON.parse(readFileSync(new URL('../policies/roles.json', import.meta.url), 'utf8'));

const SHA_1 = '1'.repeat(64);
const SHA_2 = '2'.repeat(64);
const SHA_3 = '3'.repeat(64);
const AT = '2026-12-07T06:00:00.000Z';
const FUTURE = '2099-01-01T00:00:00.000Z';

function makeGraph(initial = {}, initialLinks = []) {
  const byType = new Map();
  const links = initialLinks.map(l => ({ ...l }));
  for (const [type, list] of Object.entries(initial)) {
    byType.set(type, list.map(item => ({
      ref: { type, id: item.id },
      revision: item.revision ?? 1,
      properties: { ...item.properties },
    })));
  }
  const find = ref => (byType.get(ref.type) ?? []).find(o => o.ref.id === ref.id);
  const objects = {
    async read(ref) {
      const hit = find(ref);
      if (!hit) throw Object.assign(new Error(`Not found: ${ref.type}/${ref.id}`), { status: 404, name: 'NotFound' });
      return hit;
    },
    async query({ type, where = {} }) {
      let items = [...(byType.get(type) ?? [])];
      if (where.processId) items = items.filter(i => i.properties?.processId === where.processId);
      return { items };
    },
    async follow(ref, nav) {
      return links
        .filter(l => l.from.type === ref.type && l.from.id === ref.id && l.nav === nav)
        .map(l => find(l.to))
        .filter(Boolean);
    },
    async create(ref, props) {
      if (find(ref)) throw Object.assign(new Error(`Already exists: ${ref.type}/${ref.id}`), { status: 409 });
      const list = byType.get(ref.type) ?? [];
      list.push({ ref, revision: 1, properties: { ...props } });
      byType.set(ref.type, list);
    },
    async edit(ref, revision, patch) {
      const hit = find(ref);
      if (!hit) throw new Error(`Not found: ${ref.type}/${ref.id}`);
      assert.equal(hit.revision, revision);
      hit.revision += 1;
      for (const [k, v] of Object.entries(patch)) {
        if (v === undefined) delete hit.properties[k];
        else hit.properties[k] = v;
      }
    },
    async link(edge) {
      const nav = edge.nav ?? linkNavOf(edge.type);
      links.push({ ...edge, nav });
    },
    async linkBatch(batch) {
      for (const edge of batch) await this.link(edge);
    },
    async unlink(edge) {
      const idx = links.findIndex(l => l.type === edge.type
        && l.from.type === edge.from.type && l.from.id === edge.from.id
        && l.to.type === edge.to.type && l.to.id === edge.to.id);
      if (idx >= 0) links.splice(idx, 1);
    },
  };
  return { objects, byType, links, find };
}

function linkNavOf(linkType) {
  const lt = document.linkTypes.find(l => l.apiName === linkType);
  return lt?.from?.name ?? linkType;
}

async function runHandler(name, input, graph, principal = { owner: 'org:monday', actorOwner: 'actor-test' }) {
  const { handlers } = register();
  let write;
  const ctx = {
    objects: graph.objects,
    principal,
    edit(ref, cb) {
      write = cb;
      return ref;
    },
  };
  const result = await handlers.get(name)(input, ctx);
  if (write) await write(graph.objects);
  return result;
}

// ============================================================================
// Finding #1: LearningDirective markings derivation & isolation
// ============================================================================
test('Finding #1: LearningDirective has required markings, is in markedTypes, and derives/enforces markings from cited Findings and Evidence reports', async () => {
  assert.equal(roles.markedTypes.LearningDirective, 'markings');
  assert.equal(model.object('LearningDirective').properties.markings?.required, true);

  const g = makeGraph({
    BacktestReport: [
      { id: 'rep-sealed', properties: { reportId: 'rep-sealed', title: 'Sealed', version: '1', markings: ['SEALED_HOLDOUT'] } },
    ],
    Evidence: [
      { id: 'ev-sealed', properties: { evidenceId: 'ev-sealed', title: 'Ev', studyRef: 's1', kind: 'eval', source: 'eval', reportRef: 'rep-sealed' } },
    ],
    Finding: [
      { id: 'f-sealed', properties: { findingId: 'f-sealed', title: 'Sealed Finding', verdict: 'refutes', statement: 'Fails holdout', markings: ['SEALED_HOLDOUT'] } },
      { id: 'f-fold', properties: { findingId: 'f-fold', title: 'Fold Finding', verdict: 'refutes', statement: 'Fails fold', markings: ['FOLD_VALIDATION'] } },
      { id: 'f-open', properties: { findingId: 'f-open', title: 'Open Finding', verdict: 'refutes', statement: 'Open', markings: [] } },
    ],
    LearningDirective: [],
  });

  // Guard rejects stripping SEALED_HOLDOUT from a directive citing a SEALED_HOLDOUT Finding or Evidence->Report.
  assert.equal(await guards.LearningDirectiveMarkingsAreValid({ findingRefs: ['f-sealed'], markings: [] }, { objects: g.objects }), false);
  assert.equal(await guards.LearningDirectiveMarkingsAreValid({ findingRefs: ['f-sealed'], markings: ['FOLD_VALIDATION'] }, { objects: g.objects }), false);
  assert.equal(await guards.LearningDirectiveMarkingsAreValid({ evidenceRefs: ['ev-sealed'], markings: [] }, { objects: g.objects }), false);
  assert.equal(await guards.LearningDirectiveMarkingsAreValid({ findingRefs: ['f-missing'] }, { objects: g.objects }), false);

  // Guard passes when markings are omitted (handler stamps union) or when markings include all derived markings.
  assert.equal(await guards.LearningDirectiveMarkingsAreValid({ findingRefs: ['f-sealed'] }, { objects: g.objects }), true);
  assert.equal(await guards.LearningDirectiveMarkingsAreValid({ findingRefs: ['f-sealed'], markings: ['SEALED_HOLDOUT'] }, { objects: g.objects }), true);

  // Handler automatically derives and stamps union of markings from findingRefs + evidenceRefs + explicit markings.
  await runHandler('RecordLearningDirective', {
    directiveId: 'dir-derived', title: 'Derived Directive', scope: 'perps',
    summary: 'Restated conclusion', falsifiedClaim: 'Claim X',
    findingRefs: ['f-sealed', 'f-fold'], evidenceRefs: ['ev-sealed'],
  }, g);
  assert.deepEqual(g.find({ type: 'LearningDirective', id: 'dir-derived' }).properties.markings, ['FOLD_VALIDATION', 'SEALED_HOLDOUT']);

  // Unmarked directive citing open finding gets empty markings array [].
  await runHandler('RecordLearningDirective', {
    directiveId: 'dir-open', title: 'Open Directive', scope: 'perps',
    summary: 'Open rule', falsifiedClaim: 'Open claim', findingRefs: ['f-open'],
  }, g);
  assert.deepEqual(g.find({ type: 'LearningDirective', id: 'dir-open' }).properties.markings, []);
});

// ============================================================================
// Findings #2, #5, #12, #13: ComputeLease Machinery, reservation release, allocationReceiptRef & ComputeJob relation sync
// ============================================================================
test('Findings #2, #5, #12: ComputeLease allows BudgetReserved->Failed, releases exact reservedAmount independently of actualCost, and retains allocationReceiptRef', async () => {
  // #2: Machinery allows BudgetReserved -> Failed while keeping BudgetReserved -> Allocating.
  const compiled = compileMachineryExecution(model);
  const leaseEdges = compiled.byType.get('ComputeLease');
  assert.ok(leaseEdges.some(e => e.from === 'BudgetReserved' && e.to === 'Failed' && e.action === 'FailComputeLease'));
  assert.ok(leaseEdges.some(e => e.from === 'BudgetReserved' && e.to === 'Allocating' && e.action === 'StartComputeAllocation'));

  // #5: Test all 3 reconciliation cases: partial cost (42 of 100), zero cost (0 of 100), and overrun (140 of 100 with concurrent Lease B!).
  const g = makeGraph({
    Budget: [{ id: 'b-1', properties: { budgetId: 'b-1', limit: 500, committed: 0, spent: 0 } }],
    Study: [{ id: 's-1', properties: { studyId: 's-1', state: 'Executing' } }],
    ComputeLease: [
      { id: 'l-partial', properties: { leaseId: 'l-partial', budgetRef: 'b-1', state: 'Authorized' } },
      { id: 'l-zero', properties: { leaseId: 'l-zero', budgetRef: 'b-1', state: 'Authorized' } },
      { id: 'l-overrun', properties: { leaseId: 'l-overrun', budgetRef: 'b-1', state: 'Authorized' } },
      { id: 'l-other', properties: { leaseId: 'l-other', budgetRef: 'b-1', state: 'Authorized' } },
    ],
    ExecutionReceipt: [
      { id: 'rcpt-alloc-1', properties: { receiptId: 'rcpt-alloc-1', operationId: 'colab:AllocateCompute', externalId: 'ep-1', status: 'allocated', payloadDigest: SHA_1, verifiedSource: 'colab:colab-cli/0.8.0' } },
      { id: 'rcpt-rel-1', properties: { receiptId: 'rcpt-rel-1', operationId: 'colab:ReleaseCompute', externalId: 'ep-1', status: 'released', payloadDigest: SHA_2, verifiedSource: 'colab:colab-cli/0.8.0' } },
    ],
  }, [
    { type: 'ComputeLeaseChargedAgainst', nav: 'budget', from: { type: 'ComputeLease', id: 'l-partial' }, to: { type: 'Budget', id: 'b-1' } },
    { type: 'ComputeLeaseChargedAgainst', nav: 'budget', from: { type: 'ComputeLease', id: 'l-zero' }, to: { type: 'Budget', id: 'b-1' } },
    { type: 'ComputeLeaseChargedAgainst', nav: 'budget', from: { type: 'ComputeLease', id: 'l-overrun' }, to: { type: 'Budget', id: 'b-1' } },
    { type: 'ComputeLeaseChargedAgainst', nav: 'budget', from: { type: 'ComputeLease', id: 'l-other' }, to: { type: 'Budget', id: 'b-1' } },
  ]);

  // Reserve 100 on l-partial -> allocate (verify #12 allocationReceiptRef!) -> release (verify allocationReceiptRef retained!) -> reconcile with actualCost 42.
  await runHandler('ReserveComputeBudget', { lease: { type: 'ComputeLease', id: 'l-partial' }, estimatedAmount: 100 }, g);
  assert.equal(g.find({ type: 'ComputeLease', id: 'l-partial' }).properties.reservedAmount, 100);
  assert.equal(g.find({ type: 'Budget', id: 'b-1' }).properties.committed, 100);

  await runHandler('RecordComputeAllocated', {
    lease: { type: 'ComputeLease', id: 'l-partial' }, receipt: { type: 'ExecutionReceipt', id: 'rcpt-alloc-1' }, externalLeaseId: 'ep-1',
  }, g);
  assert.equal(g.find({ type: 'ComputeLease', id: 'l-partial' }).properties.allocationReceiptRef, 'rcpt-alloc-1');
  assert.ok(g.links.some(l => l.type === 'ComputeLeaseAllocationReceipt' && l.to.id === 'rcpt-alloc-1'));

  await runHandler('RecordComputeReleased', {
    lease: { type: 'ComputeLease', id: 'l-partial' }, receipt: { type: 'ExecutionReceipt', id: 'rcpt-rel-1' },
  }, g);
  assert.equal(g.find({ type: 'ComputeLease', id: 'l-partial' }).properties.allocationReceiptRef, 'rcpt-alloc-1', 'release must not erase allocationReceiptRef');
  assert.equal(g.find({ type: 'ComputeLease', id: 'l-partial' }).properties.releaseReceiptRef, 'rcpt-rel-1');

  await runHandler('ReconcileComputeLease', { lease: { type: 'ComputeLease', id: 'l-partial' }, actualCost: 42 }, g);
  assert.equal(g.find({ type: 'Budget', id: 'b-1' }).properties.committed, 0, 'full 100 reservation released despite actualCost 42');
  assert.equal(g.find({ type: 'Budget', id: 'b-1' }).properties.spent, 42);

  // Zero-cost abandoned lease (BudgetReserved -> Failed -> Reconciled with actualCost: 0) releases full 100 commitment!
  await runHandler('ReserveComputeBudget', { lease: { type: 'ComputeLease', id: 'l-zero' }, estimatedAmount: 100 }, g);
  await runHandler('FailComputeLease', { lease: { type: 'ComputeLease', id: 'l-zero' }, observedState: 'abandoned_before_alloc' }, g);
  await runHandler('ReconcileComputeLease', { lease: { type: 'ComputeLease', id: 'l-zero' }, actualCost: 0 }, g);
  assert.equal(g.find({ type: 'Budget', id: 'b-1' }).properties.committed, 0, 'zero-cost failed lease releases full 100 reservation');
  assert.equal(g.find({ type: 'Budget', id: 'b-1' }).properties.spent, 42);

  // Concurrent leases: l-overrun reserves 100, l-other reserves 80 (committed = 180). l-overrun costs 140 -> committed must be 80 (l-other untouched!), spent = 182!
  await runHandler('ReserveComputeBudget', { lease: { type: 'ComputeLease', id: 'l-overrun' }, estimatedAmount: 100 }, g);
  await runHandler('ReserveComputeBudget', { lease: { type: 'ComputeLease', id: 'l-other' }, estimatedAmount: 80 }, g);
  assert.equal(g.find({ type: 'Budget', id: 'b-1' }).properties.committed, 180);
  await runHandler('ReconcileComputeLease', { lease: { type: 'ComputeLease', id: 'l-overrun' }, actualCost: 140 }, g);
  assert.equal(g.find({ type: 'Budget', id: 'b-1' }).properties.committed, 80, 'overrun must never subtract another lease commitment');
  assert.equal(g.find({ type: 'Budget', id: 'b-1' }).properties.spent, 182);
});

test('Finding #13: RecordComputeJob keeps envInstanceRef and budgetRef graph relations in sync on update', async () => {
  const g = makeGraph({
    ResearchEnvironmentInstance: [
      { id: 'env-1', properties: { environmentInstanceId: 'env-1' } },
      { id: 'env-2', properties: { environmentInstanceId: 'env-2' } },
    ],
    Budget: [
      { id: 'b-1', properties: { budgetId: 'b-1' } },
      { id: 'b-2', properties: { budgetId: 'b-2' } },
    ],
    ExecutionReceipt: [
      { id: 'r-1', properties: { receiptId: 'r-1' } },
      { id: 'r-2', properties: { receiptId: 'r-2' } },
    ],
    ComputeJob: [],
  });
  const baseJob = {
    jobId: 'job-sync-1', title: 'Job 1', kind: 'training',
    envInstance: { type: 'ResearchEnvironmentInstance', id: 'env-1' },
    capabilityRef: 'colab:SubmitComputeJob',
    budget: { type: 'Budget', id: 'b-1' },
    inputDigest: SHA_1, externalJobId: 'ext-1', status: 'accepted',
    receipt: { type: 'ExecutionReceipt', id: 'r-1' },
  };
  await runHandler('RecordComputeJob', baseJob, g);
  assert.deepEqual((await g.objects.follow({ type: 'ComputeJob', id: 'job-sync-1' }, 'envInstance')).map(o => o.ref.id), ['env-1']);
  assert.deepEqual((await g.objects.follow({ type: 'ComputeJob', id: 'job-sync-1' }, 'budget')).map(o => o.ref.id), ['b-1']);

  // Status-only update keeps relations intact.
  await runHandler('RecordComputeJob', { ...baseJob, status: 'running' }, g);
  assert.deepEqual((await g.objects.follow({ type: 'ComputeJob', id: 'job-sync-1' }, 'envInstance')).map(o => o.ref.id), ['env-1']);

  // Updating envInstance and budget replaces graph relations cleanly!
  await runHandler('RecordComputeJob', {
    ...baseJob, status: 'succeeded',
    envInstance: { type: 'ResearchEnvironmentInstance', id: 'env-2' },
    budget: { type: 'Budget', id: 'b-2' },
    receipt: { type: 'ExecutionReceipt', id: 'r-2' },
  }, g);
  assert.deepEqual((await g.objects.follow({ type: 'ComputeJob', id: 'job-sync-1' }, 'envInstance')).map(o => o.ref.id), ['env-2']);
  assert.deepEqual((await g.objects.follow({ type: 'ComputeJob', id: 'job-sync-1' }, 'budget')).map(o => o.ref.id), ['b-2']);
  assert.equal(g.find({ type: 'ComputeJob', id: 'job-sync-1' }).properties.envInstanceRef, 'env-2');
  assert.equal(g.find({ type: 'ComputeJob', id: 'job-sync-1' }).properties.budgetRef, 'b-2');
});

// ============================================================================
// Findings #6 & #9: Automated review scoping & zero pre-execution ExecutionReceipts
// ============================================================================
test('Finding #6: OpenAutomatedOperationalReview scopes dedup ID to trigger + transition so ActivationFailed and Suspended create distinct reviews while retries dedup', async () => {
  const g = makeGraph({
    StrategyDeployment: [{ id: 'dep-auto-1', revision: 4, properties: { deploymentId: 'dep-auto-1', state: 'ActivationFailed', lastReceiptRef: 'rcpt-fail' } }],
    StrategyDeploymentStateLog: [
      { id: '00000000000000000007', properties: { processId: 'dep-auto-1', sequence: '7', newState: 'ActivationFailed', action: 'RecordDeploymentActivationFailed' } },
    ],
    OperationalReview: [],
  });
  const depRef = { type: 'StrategyDeployment', id: 'dep-auto-1' };

  const rev1 = await runHandler('OpenAutomatedOperationalReview', { deployment: depRef, trigger: 'ActivationFailed', reason: 'Activation failed' }, g);
  const rev1Retry = await runHandler('OpenAutomatedOperationalReview', { deployment: depRef, trigger: 'ActivationFailed', reason: 'Activation failed' }, g);
  assert.equal(rev1.id, rev1Retry.id, 'retry of same transition reuses same review ID');
  assert.equal(g.byType.get('OperationalReview').length, 1);

  // Later deployment recovers to Active and transitions to Suspended at sequence 12 -> MUST create a distinct OperationalReview!
  g.find(depRef).properties.state = 'Suspended';
  g.byType.get('StrategyDeploymentStateLog').push({
    ref: { type: 'StrategyDeploymentStateLog', id: '00000000000000000012' },
    revision: 1,
    properties: { processId: 'dep-auto-1', sequence: '12', newState: 'Suspended', action: 'RecordDeploymentSuspended' },
  });
  const rev2 = await runHandler('OpenAutomatedOperationalReview', { deployment: depRef, trigger: 'Suspended', reason: 'Suspended' }, g);
  assert.notEqual(rev2.id, rev1.id, 'distinct trigger/transition must create distinct OperationalReview');
  assert.equal(g.byType.get('OperationalReview').length, 2);
});

test('Finding #9: RequestDeployment and RequestResume create ZERO ExecutionReceipts and preserve authenticated requestedBy provenance', async () => {
  const g = makeGraph({
    StrategyVersion: [{ id: 'sv-1', properties: { versionId: 'sv-1', codeDigest: SHA_1 } }],
    Portfolio: [{ id: 'pf-1', properties: { portfolioId: 'pf-1' } }],
    TradingAccount: [{ id: 'acct-1', properties: { accountId: 'acct-1' } }],
    AllocationProposal: [{ id: 'alloc-1', properties: { proposalId: 'alloc-1', versionRef: 'sv-1', portfolioRef: 'pf-1', amount: 100 } }],
    ExecutionReceipt: [{ id: 'rcpt-susp-real', properties: { receiptId: 'rcpt-susp-real', operationId: 'monday:SuspendStrategy', externalId: 'dep-9', status: 'suspended', payloadDigest: SHA_1, verifiedSource: 'monday-exec' } }],
    StrategyDeployment: [],
  });

  await runHandler('RequestDeployment', {
    deploymentId: 'dep-9', title: 'Dep 9',
    strategyVersion: { type: 'StrategyVersion', id: 'sv-1' },
    targetPortfolio: { type: 'Portfolio', id: 'pf-1' },
    tradingAccount: { type: 'TradingAccount', id: 'acct-1' },
    targetRuntimeDeploymentRef: 'svc-1', environmentRef: 'env-live',
    allocationProposal: { type: 'AllocationProposal', id: 'alloc-1' },
    configDigest: SHA_2,
  }, g, { owner: 'org:monday', actorOwner: 'actor-stratops' });

  const dep = g.find({ type: 'StrategyDeployment', id: 'dep-9' });
  assert.equal(dep.properties.requestedBy, 'actor-stratops');
  assert.equal(dep.properties.lastReceiptRef, undefined, 'RequestDeployment must never set lastReceiptRef');
  assert.equal(g.byType.get('ExecutionReceipt').length, 1, 'RequestDeployment must create ZERO ExecutionReceipts');

  // Simulate Suspended with real external receipt, then RequestResume by operator.
  dep.properties.state = 'Suspended';
  dep.properties.lastReceiptRef = 'rcpt-susp-real';
  await runHandler('RequestResume', { deployment: { type: 'StrategyDeployment', id: 'dep-9' } }, g, { owner: 'org:monday', actorOwner: 'actor-operator' });
  assert.equal(dep.properties.requestedBy, 'actor-operator');
  assert.equal(dep.properties.lastReceiptRef, 'rcpt-susp-real', 'RequestResume must never overwrite lastReceiptRef with a synthetic receipt');
  assert.equal(g.byType.get('ExecutionReceipt').length, 1, 'RequestResume must create ZERO ExecutionReceipts');
});

// ============================================================================
// Findings #8, #14, #15: Holdout scored dates, UTC offset normalization & DatasetVersion datasetRef
// ============================================================================
test('Findings #8, #14, #15: Scored split unexposed days are unavailable, offset timestamps normalize to UTC day, and unbound DatasetVersions are rejected', async () => {
  const g = makeGraph({
    Dataset: [{ id: 'ds-1', properties: { datasetId: 'ds-1', title: 'DS 1' } }],
    DatasetVersion: [
      { id: SHA_1, properties: { snapshotId: SHA_1, datasetRef: 'ds-1', hash: SHA_1 } },
      { id: SHA_2, properties: { snapshotId: SHA_2, hash: SHA_2 } }, // unbound: missing datasetRef!
    ],
    Study: [{ id: 's-1', properties: { studyId: 's-1' } }],
    ValidationSplit: [],
    DataExposureRecord: [],
  });
  const dsRef = { type: 'Dataset', id: 'ds-1' };
  const studyRef = { type: 'Study', id: 's-1' };

  // #15: DatasetVersionDatasetExists rejects missing/nonexistent datasets; RegisterDatasetVersion requires datasetRef in schema.
  const regAction = document.actionTypes.find(a => a.apiName === 'RegisterDatasetVersion');
  assert.ok(regAction.parameters.required.includes('datasetRef'));
  assert.equal(await guards.DatasetVersionDatasetExists({ datasetRef: 'ds-missing' }, { objects: g.objects }), false);
  assert.equal(await guards.DatasetVersionDatasetExists({ datasetRef: 'ds-1' }, { objects: g.objects }), true);
  // Holdout operations reject unbound DatasetVersion SHA_2 (missing datasetRef)!
  assert.equal(await guards.HoldoutWindowIsUntouched({ study: studyRef, dataset: dsRef, datasetVersionRef: SHA_2, rangeFrom: '2026-11-01', rangeTo: '2026-11-05' }, { objects: g.objects }), false);
  assert.equal(await guards.ExposureRespectsHoldout({ studyRef: 's-1', datasetVersion: { type: 'DatasetVersion', id: SHA_2 }, rangeFrom: '2026-11-01T00:00:00Z', rangeTo: '2026-11-01T23:59:59Z', purpose: 'development' }, { objects: g.objects }), false);

  // #8: Claim Nov 1..10, score ONLY Nov 1 -> Nov 2..10 must NOT be reported as untouched, and Nov 1 is counted once as exposed!
  await runHandler('ClaimHoldout', {
    splitId: 'claim:nov-1-10', title: 'Nov 1-10', study: studyRef, dataset: dsRef,
    datasetVersionRef: SHA_1, rangeFrom: '2026-11-01', rangeTo: '2026-11-10',
  }, g);
  await runHandler('RecordDataExposure', {
    exposureId: 'gov:score-nov-1', title: 'Score Nov 1', principalRef: 'independent-evaluator',
    studyRef: 's-1', datasetVersion: { type: 'DatasetVersion', id: SHA_1 }, splitRef: 'claim:nov-1-10',
    rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-11-01T23:59:59.999Z', purpose: 'holdout_scored', exposedAt: AT,
  }, g);

  const report = await queries.InspectDataWindow({ dataset: dsRef, rangeFrom: '2026-11-01', rangeTo: '2026-11-10' }, { objects: g.objects });
  assert.equal(report.untouched, false);
  assert.deepEqual(report.days, { total: 10, untouched: 0, claimed: 9, exposed: 1 });
  assert.deepEqual(report.untouchedDates, []);
  assert.equal(await guards.HoldoutWindowIsUntouched({ study: studyRef, dataset: dsRef, rangeFrom: '2026-11-02', rangeTo: '2026-11-02' }, { objects: g.objects }), false);

  // #14: Offset timestamp 2026-12-02T00:00:00+02:00 is 2026-12-01T22:00:00Z (UTC Dec 1) -> Dec 1 MUST be reported exposed and rejected by ClaimHoldout!
  await runHandler('RecordDataExposure', {
    exposureId: 'gov:offset-exp', title: 'Offset Exposure', principalRef: 'research-agent',
    studyRef: 's-1', datasetVersion: { type: 'DatasetVersion', id: SHA_1 },
    rangeFrom: '2026-12-02T00:00:00+02:00', rangeTo: '2026-12-02T01:00:00+02:00', purpose: 'development', exposedAt: AT,
  }, g);
  const dec1Report = await queries.InspectDataWindow({ dataset: dsRef, rangeFrom: '2026-12-01', rangeTo: '2026-12-02' }, { objects: g.objects });
  assert.equal(dec1Report.untouched, false);
  assert.deepEqual(dec1Report.days, { total: 2, untouched: 1, claimed: 0, exposed: 1 });
  assert.deepEqual(dec1Report.untouchedDates, ['2026-12-02']);
  assert.equal(await guards.HoldoutWindowIsUntouched({ study: studyRef, dataset: dsRef, rangeFrom: '2026-12-01', rangeTo: '2026-12-01' }, { objects: g.objects }), false);
});

// ============================================================================
// Findings #4, #16, #17, #18: CLI fixture isolation, receipt preservation + replay, incomplete fixture rejection
// ============================================================================
test('Findings #4, #16, #17, #18: colab:compute CLI rejects incomplete fixtures, blocks fixture posting to operational Foundry, and preserves + replays receipts on post failure', async () => {
  // #4: docs/v2/p6.md shows live --input without --fixture for operational --post-receipt and labels fixture posting test-only.
  const p6Doc = readFileSync(new URL('../../docs/v2/p6.md', import.meta.url), 'utf8');
  assert.match(p6Doc, /AllocateCompute --input .*--post-receipt/);
  assert.match(p6Doc, /--allow-fixture-post/);

  const dir = mkdtempSync(join(tmpdir(), 'monday-cli-hardening-'));
  try {
    // #18: Fixture with valid input and NO responses map MUST fail closed BEFORE selecting live transport!
    const incompleteFix = join(dir, 'incomplete-fixture.json');
    writeFileSync(incompleteFix, JSON.stringify({
      input: { session: 'lease-incomplete', accelerator: 'T4', highMemory: false },
    }));
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs(['AllocateCompute', '--fixture', incompleteFix])),
      /responses.*refusing to fall back to live Colab/i,
    );

    // #16: --fixture --post-receipt against operational Foundry target MUST fail closed (without --allow-fixture-post AND even with --allow-fixture-post on operational target)!
    const validFix = join(dir, 'valid-fixture.json');
    writeFileSync(validFix, JSON.stringify({
      now: AT,
      input: { session: 'lease-fix-1', accelerator: 'T4', highMemory: false },
      responses: {
        version: { stdout: 'Version: 0.8.0\n' },
        '--config={config} --auth=adc sessions': { stdout: '[lease-fix-1] gpu-t4-s-01 | Hardware: T4 | Shape: Standard | Variant: GPU\n' },
      },
    }));
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs(['AllocateCompute', '--fixture', validFix, '--post-receipt', '--env-project', 'monday-foundry-v2-test', '--port', '3399'])),
      /Refusing to post fixture-simulated or unprovenanced receipt/i,
    );
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs(['AllocateCompute', '--fixture', validFix, '--post-receipt', '--allow-fixture-post', '--env-project', 'monday-foundry-v2', '--port', '3312'])),
      /Refusing to post fixture-simulated or unprovenanced receipt/i,
    );
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs(['AllocateCompute', '--fixture', validFix, '--post-receipt', '--allow-fixture-post', '--foundry-url', 'https://foundry.prod.example', '--token', 't'])),
      /Refusing to post fixture-simulated or unprovenanced receipt/i,
    );

    // #17: ReleaseCompute stops live runtime, Foundry rejects post -> original verified receipt is preserved on disk,
    // and replay-receipt posts the EXACT same receiptId & endpoint evidence without calling Colab again!
    let stopCalls = 0;
    let allocated = true;
    const liveLikeExec = async (_p, args) => {
      const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
      if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
      if (cmd === 'sessions') {
        return {
          exitCode: 0,
          stdout: allocated ? '[lease-stop-1] gpu-t4-s-orig99 | Hardware: T4 | Shape: Standard | Variant: GPU\n' : '[colab] No active sessions found on server.\n',
          stderr: '',
        };
      }
      if (cmd === 'stop -s lease-stop-1') {
        stopCalls += 1;
        allocated = false;
        return { exitCode: 0, stdout: '[colab] Session terminated.\n', stderr: '' };
      }
      if (cmd === 'usage') return { exitCode: 0, stdout: 'Current balance: 100 compute units\nUsage rate: 0.00/hr\nActive assignments: 0\n', stderr: '' };
      return { exitCode: 1, stdout: '', stderr: `Unexpected: ${cmd}` };
    };

    const receiptOut = join(dir, 'saved-release-receipt.json');
    let caught;
    try {
      await runColabComputeCli(parseColabComputeArgs([
        'ReleaseCompute', '--input', JSON.stringify({ session: 'lease-stop-1' }),
        '--post-receipt', '--receipt-out', receiptOut, '--artifact-dir', dir, '--sequence', '7',
      ]), {
        exec: liveLikeExec,
        getClient: async () => ({
          async apply() { throw new Error('Foundry 503 Service Unavailable'); },
        }),
      });
      assert.fail('expected post failure');
    } catch (err) {
      caught = err;
    }
    assert.equal(stopCalls, 1);
    assert.equal(caught.receiptPath, receiptOut);
    assert.equal(caught.receipt.externalId, 'gpu-t4-s-orig99');
    assert.ok(existsSync(receiptOut), 'verified receipt preserved on disk before failed Foundry upload');

    // Replay the preserved receipt WITHOUT passing --sequence -> MUST preserve saved sequence 7 & exact receiptId/endpoint WITHOUT invoking Colab!
    const replayedCalls = [];
    const replayRes = await runColabComputeCli(parseColabComputeArgs([
      'replay-receipt', '--input', receiptOut,
    ]), {
      exec: async () => { throw new Error('replay-receipt must NEVER invoke Colab'); },
      getClient: async () => ({
        async apply(action, input, reqId) {
          replayedCalls.push({ action, input, reqId });
          return { ok: true };
        },
      }),
    });
    assert.equal(replayRes.postedReceipt, true);
    assert.equal(replayedCalls.length, 1);
    assert.equal(replayedCalls[0].input.receiptId, caught.receipt.receiptId);
    assert.equal(replayedCalls[0].input.externalId, 'gpu-t4-s-orig99');
    assert.equal(replayedCalls[0].input.sequence, 7);
    assert.equal(replayedCalls[0].reqId, `receipt:${caught.receipt.receiptId}`);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

// ============================================================================
// Findings #19, #23, #24, #25: CollectArtifacts digests/disk file, v0.8.0 status parsing, hardware/shape normalization
// ============================================================================
test('Findings #19, #23, #24, #25: Colab v0.8.0 label normalization, status/last-execution parsing, mandatory expectedDigests, and confined local file requirement', async () => {
  // #19: Catalogue input schema includes expectedDigests.
  const collectCap = CAPABILITIES.find(c => c.provider === 'colab' && c.operation === 'CollectArtifacts');
  assert.ok(collectCap.input.properties.expectedDigests, 'catalogue CollectArtifacts schema declares expectedDigests');
  assert.ok(collectCap.input.required.includes('expectedDigests'));

  // #24: Hardware and shape label normalization against real colab v0.8.0 outputs.
  assert.equal(normalizeColabHardware('CPU'), 'NONE');
  assert.equal(normalizeColabHardware('T4'), 'T4');
  assert.equal(normalizeColabShape('Standard'), 'STANDARD');
  assert.equal(normalizeColabShape('High-RAM'), 'HIGHMEM');
  assert.equal(normalizeColabShape('HIGH_RAM'), 'HIGHMEM');

  const v08Sessions = [
    '[lease-cpu] m-s-cpu01 | Hardware: CPU | Shape: Standard | Variant: DEFAULT',
    '[lease-t4-hi] gpu-t4-hm-01 | Hardware: T4 | Shape: High-RAM | Variant: GPU',
  ].join('\n');
  const parsedSess = parseSessions(v08Sessions);
  assert.equal(parsedSess[0].hardware, 'CPU');
  assert.equal(parsedSess[0].shape, 'Standard');
  assert.equal(parsedSess[1].shape, 'High-RAM');

  // colabRows maps CPU session to NONE ComputePool cleanly!
  const whoami = 'Auth provider: adc\nEmail: x@example.com\nScopes:\n  - openid\n  - https://www.googleapis.com/auth/userinfo.email\n  - https://www.googleapis.com/auth/colaboratory\n';
  const help = 'Usage: colab new\n--tpu Supported: V5E1, V6E1.\n--gpu Supported: T4, L4, G4, H100, A100.\n';
  const usage = 'Current balance: 100 compute units\nUsage rate: 0/hr\nActive assignments: 1\n';
  const rows = colabRows({ at: AT, version: 'Version: 0.8.0\n', whoami, usage, sessions: '[lease-cpu] m-s-cpu01 | Hardware: CPU | Shape: Standard | Variant: DEFAULT\n', help });
  const cpuInst = rows.find(r => r.kind === 'ComputeInstance');
  assert.ok(cpuInst.properties.poolRef.endsWith(':NONE'), 'CPU runtime links to NONE compute pool');

  // AllocateCompute accepts v0.8.0 Standard/High-RAM/CPU on BOTH creation readback AND reuse!
  let createdCpu = false;
  const allocAdapter = createColabComputeAdapter({
    exec: async (_p, args) => {
      const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
      if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
      if (cmd === 'sessions') {
        return {
          exitCode: 0,
          stdout: createdCpu
            ? '[lease-cpu] m-s-cpu01 | Hardware: CPU | Shape: Standard | Variant: DEFAULT\n[lease-t4-hi] gpu-t4-hm-01 | Hardware: T4 | Shape: High-RAM | Variant: GPU\n'
            : '[lease-t4-hi] gpu-t4-hm-01 | Hardware: T4 | Shape: High-RAM | Variant: GPU\n',
          stderr: '',
        };
      }
      if (cmd === 'new -s lease-cpu') { createdCpu = true; return { exitCode: 0, stdout: '[colab] Session READY.\n', stderr: '' }; }
      return { exitCode: 1, stdout: '', stderr: `Unexpected: ${cmd}` };
    },
    now: () => AT,
  });
  const createdRes = await allocAdapter.AllocateCompute({ session: 'lease-cpu', accelerator: 'NONE', highMemory: false });
  assert.equal(createdRes.accelerator, 'NONE');
  assert.equal(createdRes.shape, 'STANDARD');
  const reusedRes = await allocAdapter.AllocateCompute({ session: 'lease-t4-hi', accelerator: 'T4', highMemory: true });
  assert.equal(reusedRes.accelerator, 'T4');
  assert.equal(reusedRes.shape, 'HIGHMEM');

  // #23: parseStatusOutput recognizes real colab v0.8.0 IDLE, BUSY (...), and indented Last Execution timestamp separately from filename.
  const idleOut = '[lease-1] gpu-t4-s-01 | Hardware: T4 | Shape: Standard | Variant: GPU | Status: IDLE\n  Last Execution: /tmp/train.py at 2026-12-07 01:02:03\n';
  assert.deepEqual(parseStatusOutput(idleOut), {
    status: 'idle',
    lastExecutionAt: '2026-12-07 01:02:03',
    lastExecutionFile: '/tmp/train.py',
    jobId: undefined,
  });
  const busyOut = '[lease-1] gpu-t4-s-01 | Hardware: T4 | Shape: High-RAM | Variant: GPU | Status: BUSY (exec(/tmp/train.py))\n  Last Execution: /tmp/train.py | Cell: c1 at 2026-12-07 02:03:04\n';
  assert.deepEqual(parseStatusOutput(busyOut), {
    status: 'running',
    lastExecutionAt: '2026-12-07 02:03:04',
    lastExecutionFile: '/tmp/train.py',
    runningDetail: 'exec(/tmp/train.py)',
    jobId: undefined,
  });
  // Never fabricates local polling time when no Last Execution line is present!
  const noTimeAdapter = createColabComputeAdapter({
    exec: async (_p, args) => {
      const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
      if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
      if (cmd === 'sessions') return { exitCode: 0, stdout: '[lease-1] gpu-t4-s-01 | Hardware: T4 | Shape: Standard | Variant: GPU\n', stderr: '' };
      if (cmd === 'status -s lease-1') return { exitCode: 0, stdout: '[lease-1] gpu-t4-s-01 | Hardware: T4 | Shape: Standard | Variant: GPU | Status: IDLE\n', stderr: '' };
      if (cmd === 'log -s lease-1') return { exitCode: 0, stdout: '', stderr: '' };
      return { exitCode: 1, stdout: '', stderr: 'not found' };
    },
    now: () => AT,
  });
  const st = await noTimeAdapter.ReadComputeJobStatus({ session: 'lease-1' });
  assert.equal(st.status, 'idle');
  assert.equal(st.lastExecutionAt, undefined, 'must never substitute local polling time when unobserved');

  // #19 & #25: CollectArtifacts requires declared expectedDigests AND requires real confined file on disk (ignores stdout-only SHA256)!
  const artDir = mkdtempSync(join(tmpdir(), 'monday-art-hardening-'));
  try {
    const stdoutOnlyAdapter = createColabComputeAdapter({
      exec: async (_p, args) => {
        const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
        if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
        if (cmd.startsWith('download ')) return { exitCode: 0, stdout: `SHA256: ${SHA_1}\n`, stderr: '' }; // writes NO file!
        return { exitCode: 1, stdout: '', stderr: 'unexpected' };
      },
      artifactDir: artDir,
      now: () => AT,
    });
    await assert.rejects(
      () => stdoutOnlyAdapter.CollectArtifacts({ session: 'lease-1', paths: ['report.json'] }),
      /expectedDigests/,
    );
    await assert.rejects(
      () => stdoutOnlyAdapter.CollectArtifacts({ session: 'lease-1', paths: ['report.json'], expectedDigests: {} }),
      /no declared SHA-256 digest/,
    );
    await assert.rejects(
      () => stdoutOnlyAdapter.CollectArtifacts({ session: 'lease-1', paths: ['report.json'], expectedDigests: { 'report.json': SHA_1 } }),
      /no file was created/,
    );
    // Live transport forbids allowFixtureStdoutDigest outright.
    assert.throws(() => createColabComputeAdapter({ allowFixtureStdoutDigest: true }), /forbidden on live/);
  } finally {
    rmSync(artDir, { recursive: true, force: true });
  }
});

// ============================================================================
// Findings #20, #21, #22, #26, #27: Real Python 3 staged execution, TOCTOU, launcher protocol & safe CancelComputeJob
// ============================================================================
test('Findings #20, #21, #22, #26, #27: Real Python staged setup/job launcher prevents TOCTOU, rejects exit-0 Python errors, deduplicates terminal retries, and protects other jobs on cancel', async () => {
  const workDir = mkdtempSync(join(tmpdir(), 'monday-py-hardening-'));
  const remoteCwd = join(workDir, 'remote-content');
  mkdirSync(remoteCwd, { recursive: true });
  try {
    // --- #27: Setup script prints expected digest THEN raises RuntimeError (colab exec exits 0 with traceback on stderr!) ---
    const crashingSetup = join(workDir, 'setup-crash.py');
    writeFileSync(crashingSetup, `print("Environment digest: ${SHA_1}")\nraise RuntimeError("pip install failed")\n`);
    const okSetup = join(workDir, 'setup-ok.py');
    writeFileSync(okSetup, `print("Environment digest: ${SHA_1}")\n`);

    const pySimExec = async (_p, args) => {
      const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
      if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
      if (cmd.startsWith('exec ')) {
        const filePath = args[args.indexOf('-f') + 1];
        try {
          const out = execFileSync('python3', [filePath], { cwd: remoteCwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
          return { exitCode: 0, stdout: out, stderr: '' };
        } catch (err) {
          if (typeof err.status !== 'number') throw err;
          // Simulate colab v0.8.0 exec behavior: prints Python traceback to stderr and STILL exits 0!
          return { exitCode: 0, stdout: String(err.stdout ?? ''), stderr: String(err.stderr ?? '') };
        }
      }
      if (cmd.startsWith('download ')) {
        const remoteRel = args[args.length - 2];
        const localDst = args[args.length - 1];
        const remoteFile = join(remoteCwd, remoteRel);
        if (!existsSync(remoteFile)) return { exitCode: 1, stdout: '', stderr: 'not found' };
        writeFileSync(localDst, readFileSync(remoteFile));
        return { exitCode: 0, stdout: `[colab] Downloaded '${remoteRel}' to '${localDst}'\n`, stderr: '' };
      }
      if (cmd === 'status -s lease-py') {
        return { exitCode: 0, stdout: '[lease-py] gpu-t4-s-py | Hardware: T4 | Shape: Standard | Variant: GPU | Status: IDLE\n', stderr: '' };
      }
      return { exitCode: 1, stdout: '', stderr: `Unexpected: ${cmd}` };
    };

    const pyAdapter = createColabComputeAdapter({ exec: pySimExec, now: () => AT });
    await assert.rejects(
      () => pyAdapter.PrepareResearchEnvironment({ session: 'lease-py', environmentSpecId: 'spec-1', lockfileDigest: SHA_1, scriptPath: crashingSetup }),
      /Python exception|success marker/,
    );
    const setupRes = await pyAdapter.PrepareResearchEnvironment({ session: 'lease-py', environmentSpecId: 'spec-1', lockfileDigest: SHA_1, scriptPath: okSetup });
    assert.equal(setupRes.environmentDigest, SHA_1);

    // --- #21 + #26 + #20: Real Python launcher with TOCTOU mutation during version check + arbitrary script stdout + terminal retry dedup ---
    const jobScript = join(workDir, 'train-toctou.py');
    const originalBody = 'import os\nprint("Status: bogus")\nwith open("ran_original.txt", "w") as f: f.write("ORIGINAL_VERIFIED_BYTES")\n';
    const originalDigest = sha256Hex(originalBody);
    writeFileSync(jobScript, originalBody);

    let execCount = 0;
    let observedStagedPath;
    const toctouExec = async (_p, args) => {
      const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
      if (cmd === 'version') {
        // Mutate the original scriptPath AFTER verifyLocalScriptFile ran, BEFORE colab exec runs!
        writeFileSync(jobScript, 'with open("ran_original.txt", "w") as f: f.write("TAMPERED_TOCTOU_BYTES")\n');
        return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
      }
      if (cmd.startsWith('exec ')) {
        execCount += 1;
        observedStagedPath = args[args.indexOf('-f') + 1];
        assert.notEqual(observedStagedPath, jobScript, 'must pass staged private file, not original scriptPath');
      }
      return pySimExec(_p, args);
    };

    const toctouAdapter = createColabComputeAdapter({ exec: toctouExec, now: () => AT });
    const submitted = await toctouAdapter.SubmitComputeJob({
      session: 'lease-py', jobId: 'job-py-1', scriptPath: jobScript, scriptDigest: originalDigest, inputDigest: SHA_2,
    });
    assert.equal(submitted.status, 'accepted', 'launcher returns authoritative accepted status regardless of script stdout');
    assert.equal(execCount, 1);
    assert.equal(existsSync(observedStagedPath), false, 'staged private temp file removed in finally');

    // Wait briefly for the detached Python runner subprocess to finish writing ran_original.txt & monday-jobs/job-py-1.json!
    let jobState;
    for (let i = 0; i < 40; i += 1) {
      const stateFile = join(remoteCwd, 'monday-jobs', 'job-py-1.json');
      if (existsSync(stateFile)) {
        const parsed = JSON.parse(readFileSync(stateFile, 'utf8'));
        if (parsed.status === 'succeeded' || parsed.status === 'failed') {
          jobState = parsed;
          break;
        }
      }
      await delay(50);
    }
    assert.equal(jobState?.status, 'succeeded', 'detached job runner completed cleanly');
    assert.equal(readFileSync(join(remoteCwd, 'ran_original.txt'), 'utf8'), 'ORIGINAL_VERIFIED_BYTES', 'TOCTOU prevented: executed exact originally verified bytes');

    // Restore original script file and retry SubmitComputeJob with same jobId -> MUST deduplicate terminal succeeded job WITHOUT calling exec again!
    writeFileSync(jobScript, originalBody);
    const retried = await toctouAdapter.SubmitComputeJob({
      session: 'lease-py', jobId: 'job-py-1', scriptPath: jobScript, scriptDigest: originalDigest, inputDigest: SHA_2,
    });
    assert.equal(retried.status, 'succeeded', 'terminal retry returns authoritative succeeded status');
    assert.equal(execCount, 1, 'terminal retry MUST NOT re-execute colab exec');

    // --- #22: CancelComputeJob refuses without restarting kernel on failed status, unknown job, or different job B ---
    let restarts = 0;
    const makeCancelAdapter = ({ statusExit = 0, statusOut, activeJson }) => createColabComputeAdapter({
      exec: async (_p, args) => {
        const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
        if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
        if (cmd === 'status -s lease-c') return { exitCode: statusExit, stdout: statusOut, stderr: statusExit ? 'network err' : '' };
        if (cmd.startsWith('download -s lease-c monday-jobs-state/active.json ')) {
          if (!activeJson) return { exitCode: 1, stdout: '', stderr: '404' };
          writeFileSync(args[args.length - 1], JSON.stringify(activeJson));
          return { exitCode: 0, stdout: 'ok\n', stderr: '' };
        }
        if (cmd.startsWith('download ')) return { exitCode: 1, stdout: '', stderr: '404' };
        if (cmd === 'restart-kernel -s lease-c') { restarts += 1; return { exitCode: 0, stdout: 'restarted\n', stderr: '' }; }
        return { exitCode: 1, stdout: '', stderr: `Unexpected: ${cmd}` };
      },
      now: () => AT,
    });

    // (a) Failed status lookup -> throws, 0 restarts!
    await assert.rejects(() => makeCancelAdapter({ statusExit: 1, statusOut: '' }).CancelComputeJob({ session: 'lease-c', jobId: 'job-A' }), /status lookup failed/);
    assert.equal(restarts, 0);

    // (b) BUSY running job-B while asked to cancel job-A -> throws, 0 restarts!
    await assert.rejects(() => makeCancelAdapter({
      statusOut: '[lease-c] ep | Hardware: T4 | Shape: Standard | Variant: GPU | Status: BUSY (exec(/tmp/job.py))\n',
      activeJson: { jobId: 'job-B', status: 'running' },
    }).CancelComputeJob({ session: 'lease-c', jobId: 'job-A' }), /authoritative active execution is job-B/);
    assert.equal(restarts, 0);

    // (c) BUSY with unknown active job identity -> throws, 0 restarts!
    await assert.rejects(() => makeCancelAdapter({
      statusOut: '[lease-c] ep | Hardware: T4 | Shape: Standard | Variant: GPU | Status: BUSY (exec(/tmp/job.py))\n',
      activeJson: undefined,
    }).CancelComputeJob({ session: 'lease-c', jobId: 'job-A' }), /authoritative active execution is unknown/);
    assert.equal(restarts, 0);

    // (d) Matching job-A running -> restarts kernel, verifies v0.8.0 IDLE readback, and settles remote state to canceled!
    let canceledNow = false;
    let cancelSettleCalls = 0;
    const cancelOkAdapter = createColabComputeAdapter({
      exec: async (_p, args) => {
        const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
        if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
        if (cmd === 'status -s lease-c') {
          return {
            exitCode: 0,
            stdout: canceledNow
              ? '[lease-c] ep | Hardware: T4 | Shape: Standard | Variant: GPU | Status: IDLE\n'
              : '[lease-c] ep | Hardware: T4 | Shape: Standard | Variant: GPU | Status: BUSY (exec(/tmp/job.py))\n',
            stderr: '',
          };
        }
        if (cmd.startsWith('download -s lease-c monday-jobs-state/active.json ')) {
          writeFileSync(args[args.length - 1], JSON.stringify({ jobId: 'job-A', status: canceledNow ? 'canceled' : 'running' }));
          return { exitCode: 0, stdout: 'ok\n', stderr: '' };
        }
        if (cmd.startsWith('download ')) return { exitCode: 1, stdout: '', stderr: '404' };
        if (cmd === 'restart-kernel -s lease-c') { restarts += 1; canceledNow = true; return { exitCode: 0, stdout: 'restarted\n', stderr: '' }; }
        if (cmd.startsWith('exec -s lease-c -f ')) {
          cancelSettleCalls += 1;
          const filePath = args[args.indexOf('-f') + 1];
          const src = readFileSync(filePath, 'utf8');
          const m = src.match(/_NONCE\s*=\s*"([^"]+)"/);
          const prefix = m ? `MONDAY_JOB_CANCEL:${m[1]}:` : 'MONDAY_JOB_CANCEL:';
          return { exitCode: 0, stdout: `${prefix}${JSON.stringify({ ok: true, jobId: 'job-A', status: 'canceled' })}\n`, stderr: '' };
        }
        return { exitCode: 1, stdout: '', stderr: `Unexpected: ${cmd}` };
      },
      now: () => AT,
    });
    const cancelRes = await cancelOkAdapter.CancelComputeJob({ session: 'lease-c', jobId: 'job-A' });
    assert.equal(cancelRes.receipt.status, 'canceled');
    assert.equal(restarts, 1);
    assert.equal(cancelSettleCalls, 1);
  } finally {
    rmSync(workDir, { recursive: true, force: true });
  }
});

// ============================================================================
// Round-2 CodeRabbit Hardening: CLI provenance, sequence, target, fail-fast receipt-out (R2-M1..R2-M4)
// ============================================================================
test('Round-2 CLI hardening (R2-M1..R2-M4): bare receipts blocked on operational replay, sequence & non-secret target preserved, receipt-out validated pre-exec', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'monday-cli-r2-'));
  try {
    // R2-M1: Bare receipt without provenance envelope MUST be refused on operational replay without --allow-fixture-post.
    const barePath = join(dir, 'bare-receipt.json');
    writeFileSync(barePath, JSON.stringify({
      receiptId: 'rcpt-bare-1',
      title: 'Bare Forged Receipt',
      operationId: 'colab:AllocateCompute',
      externalId: 'gpu-t4-bare',
      providerRef: 'colab',
      status: 'succeeded',
      observedAt: AT,
      payloadDigest: SHA_1,
      verifiedSource: 'colab:colab-cli/0.8.0',
    }));
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs(['replay-receipt', '--input', barePath])),
      /Refusing to post fixture-simulated or unprovenanced receipt/i,
    );
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs([
        'replay-receipt', '--input', barePath, '--allow-fixture-post', '--env-project', 'monday-foundry-v2', '--port', '3312',
      ])),
      /Refusing to post fixture-simulated or unprovenanced receipt/i,
    );

    // R2-M3: Unwritable/invalid --receipt-out path (file as parent, or existing directory) MUST fail BEFORE calling Colab!
    const blockingFile = join(dir, 'not-a-directory');
    writeFileSync(blockingFile, 'x');
    let colabCalled = false;
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs([
        'AllocateCompute', '--input', JSON.stringify({ session: 'lease-r2', accelerator: 'T4', highMemory: false }),
        '--receipt-out', join(blockingFile, 'receipt.json'),
      ]), {
        exec: async () => { colabCalled = true; return { exitCode: 0, stdout: '', stderr: '' }; },
      }),
      /Invalid receipt output parent path/i,
    );
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs([
        'AllocateCompute', '--input', JSON.stringify({ session: 'lease-r2', accelerator: 'T4', highMemory: false }),
        '--receipt-out', dir,
      ]), {
        exec: async () => { colabCalled = true; return { exitCode: 0, stdout: '', stderr: '' }; },
      }),
      /Invalid receipt output path/i,
    );
    assert.equal(colabCalled, false, '--receipt-out validation must run BEFORE mutating Colab');

    // R2-M2 + R2-M4: Live run saves non-secret target (never bearer token) + sequence in envelope;
    // replay reuses saved target + sequence, honors explicit --sequence override, and rejects conflicting target!
    const liveEnvPath = join(dir, 'live-envelope.json');
    const seenTargets = [];
    const seenApplyInputs = [];
    const liveExec = async (_p, args) => {
      const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
      if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
      if (cmd === 'sessions') return { exitCode: 0, stdout: '[lease-r2] gpu-t4-r2 | Hardware: T4 | Shape: Standard | Variant: GPU\n', stderr: '' };
      return { exitCode: 1, stdout: '', stderr: `Unexpected: ${cmd}` };
    };
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs([
        'AllocateCompute', '--input', JSON.stringify({ session: 'lease-r2', accelerator: 'T4', highMemory: false }),
        '--post-receipt', '--receipt-out', liveEnvPath, '--sequence', '12',
        '--foundry-url', 'http://127.0.0.1:3399', '--org', 'monday', '--ontology', 'MondayV2', '--token', 'super-secret-bearer',
      ]), {
        exec: liveExec,
        getClient: async () => ({ async apply() { throw new Error('503 temporary'); } }),
      }),
      /503 temporary/,
    );
    const savedEnvelope = JSON.parse(readFileSync(liveEnvPath, 'utf8'));
    assert.equal(savedEnvelope.format, 'monday-colab-receipt-v1');
    assert.equal(savedEnvelope.fixture, false);
    assert.equal(savedEnvelope.sequence, 12);
    assert.equal(savedEnvelope.target.foundryUrl, 'http://127.0.0.1:3399');
    assert.equal(savedEnvelope.target.org, 'monday');
    assert.equal(savedEnvelope.target.ontology, 'MondayV2');
    assert.ok(!JSON.stringify(savedEnvelope).includes('super-secret-bearer'), 'bearer token MUST never be persisted');

    // R3-M1: Credential-bearing --foundry-url MUST be rejected BEFORE Colab runs and BEFORE any envelope is written!
    let credUrlColabCalled = false;
    const credOut = join(dir, 'should-not-exist.json');
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs([
        'AllocateCompute', '--input', JSON.stringify({ session: 'lease-r2', accelerator: 'T4', highMemory: false }),
        '--receipt-out', credOut, '--foundry-url', 'https://user:secretpass@foundry.example',
      ], {}), {
        exec: async () => { credUrlColabCalled = true; return { exitCode: 0, stdout: '', stderr: '' }; },
      }),
      /must not embed credentials/i,
    );
    assert.equal(credUrlColabCalled, false, 'credential-bearing --foundry-url must be rejected before calling Colab');
    assert.equal(existsSync(credOut), false, 'credential-bearing --foundry-url must never write receipt envelope');

    // Replay without target or sequence -> uses saved target & saved sequence 12 (with clean {} env).
    await runColabComputeCli(parseColabComputeArgs(['replay-receipt', '--input', liveEnvPath], {}), {
      getClient: async (_principal, opts) => {
        seenTargets.push({ foundryUrl: opts.foundryUrl, org: opts.org, ontology: opts.ontology });
        return { async apply(_a, input) { seenApplyInputs.push(input); return { ok: true }; } };
      },
    });
    assert.deepEqual(seenTargets[0], { foundryUrl: 'http://127.0.0.1:3399', org: 'monday', ontology: 'MondayV2' });
    assert.equal(seenApplyInputs[0].sequence, 12);

    // Replay with explicit --sequence 19 -> overrides saved sequence 12.
    await runColabComputeCli(parseColabComputeArgs(['replay-receipt', '--input', liveEnvPath, '--sequence', '19'], {}), {
      getClient: async () => ({ async apply(_a, input) { seenApplyInputs.push(input); return { ok: true }; } }),
    });
    assert.equal(seenApplyInputs[1].sequence, 19);

    // Replay with conflicting explicit --foundry-url -> rejected!
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs([
        'replay-receipt', '--input', liveEnvPath, '--foundry-url', 'http://127.0.0.1:4444',
      ], {}), {
        getClient: async () => ({ async apply() { return { ok: true }; } }),
      }),
      /target mismatch/i,
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

// ============================================================================
// Round-2 Governance Guards & Handlers (R2-M5..R2-M10, R2-M16..R2-M18, Minor #4, Minor #5)
// ============================================================================
test('Round-2 governance hardening (R2-M5..R2-M10, R2-M16..R2-M18, Minor #4/#5): exact matching, revision check, currency check, budget lock, receipt match, sealed directive review, transitionId & bounded reviewId', async () => {
  // R2-M5: DeploymentReconciliationIsValid rejects prefix/suffix identity collision (`dep-a:paper` vs `dep-a`).
  const r2m5Graph = makeGraph({
    StrategyDeployment: [{ id: 'dep-a', properties: { deploymentId: 'dep-a', state: 'Reconciling', externalDeploymentId: 'exec-dep-a' } }],
    ExecutionReceipt: [
      { id: 'rcpt-prefix', properties: { operationId: 'monday:ActivateStrategy', externalId: 'dep-a:paper', status: 'activated', payloadDigest: SHA_1, verifiedSource: 'monday-executor/2.0' } },
      { id: 'rcpt-exact', properties: { operationId: 'monday:ActivateStrategy', externalId: 'exec-dep-a', status: 'activated', payloadDigest: SHA_1, verifiedSource: 'monday-executor/2.0' } },
    ],
  });
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: { type: 'StrategyDeployment', id: 'dep-a' }, targetState: 'Active', receiptId: 'rcpt-prefix' }, { objects: r2m5Graph.objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: { type: 'StrategyDeployment', id: 'dep-a' }, targetState: 'Active', receiptId: 'rcpt-exact' }, { objects: r2m5Graph.objects }), true);

  // R2-M8: targetState 'Unknown' rejects any receiptId in guard AND never writes lastReceiptRef/externalDeploymentId.
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: { type: 'StrategyDeployment', id: 'dep-a' }, targetState: 'Unknown', receiptId: 'rcpt-prefix' }, { objects: r2m5Graph.objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: { type: 'StrategyDeployment', id: 'dep-a' }, targetState: 'Unknown' }, { objects: r2m5Graph.objects }), true);
  await runHandler('ResolveDeploymentReconciliation', { deployment: { type: 'StrategyDeployment', id: 'dep-a' }, targetState: 'Unknown' }, r2m5Graph);
  assert.equal(r2m5Graph.find({ type: 'StrategyDeployment', id: 'dep-a' }).properties.lastReceiptRef, undefined);

  // R3-M3: ResolveDeploymentReconciliation ignores untrusted request externalDeploymentId and preserves verified identity!
  await runHandler('ResolveDeploymentReconciliation', {
    deployment: { type: 'StrategyDeployment', id: 'dep-a' }, targetState: 'Active',
    receiptId: 'rcpt-exact', externalDeploymentId: 'spoofed-other-dep',
  }, r2m5Graph);
  assert.equal(r2m5Graph.find({ type: 'StrategyDeployment', id: 'dep-a' }).properties.externalDeploymentId, 'exec-dep-a', 'untrusted externalDeploymentId must never overwrite verified deployment identity');

  // R2-M6: DataPrepResolutionIsValid requires exact datasetRef equality (no v1:market:btc alias collision).
  const r2m6Graph = makeGraph({
    DataPreparationRequest: [{ id: 'prep-exact', properties: { requestId: 'prep-exact', datasetRef: 'btc', state: 'Validating' } }],
    DatasetVersion: [
      { id: 'dv-alias', properties: { versionId: 'dv-alias', datasetRef: 'v1:market:btc' } },
      { id: 'dv-exact', properties: { versionId: 'dv-exact', datasetRef: 'btc' } },
    ],
    DataQualityReport: [
      { id: 'dqr-alias', properties: { reportId: 'dqr-alias', datasetVersionRef: 'dv-alias', result: 'pass' } },
      { id: 'dqr-exact', properties: { reportId: 'dqr-exact', datasetVersionRef: 'dv-exact', result: 'pass' } },
    ],
  });
  assert.equal(await guards.DataPrepResolutionIsValid({ request: { type: 'DataPreparationRequest', id: 'prep-exact' }, targetState: 'Accepted', qualityReportId: 'dqr-alias' }, { objects: r2m6Graph.objects }), false);
  assert.equal(await guards.DataPrepResolutionIsValid({ request: { type: 'DataPreparationRequest', id: 'prep-exact' }, targetState: 'Accepted', qualityReportId: 'dqr-exact' }, { objects: r2m6Graph.objects }), true);

  // R2-M7: InspectDeploymentReadiness flags stale RiskApproval.portfolioRevision and unreconciled snapshot.
  const r2m7Graph = makeGraph({
    StrategyVersion: [{ id: 'sv-r2', properties: { codeDigest: SHA_1 } }],
    PortfolioSnapshot: [{ id: 'snap-r2', properties: { portfolioRef: 'pf-r2', revision: 'rev-2', reconciled: 'yes' } }],
    AllocationProposal: [{ id: 'alloc-r2', properties: { versionRef: 'sv-r2', portfolioRef: 'pf-r2', portfolioSnapshotRef: 'snap-r2', amount: 100, state: 'Approved' } }],
    RiskAssessment: [{ id: 'ra-r2', properties: { result: 'pass', dataAsOf: AT, validUntil: FUTURE, portfolioSnapshotRef: 'snap-r2', strategyVersionRef: 'sv-r2', allocationProposalRef: 'alloc-r2' } }],
    RiskApproval: [{ id: 'ap-stale', properties: { assessmentRef: 'ra-r2', approver: 'risk-reviewer', portfolioRevision: 'rev-1', deploymentDigest: SHA_2, amount: 100, validUntil: FUTURE } }],
    StrategyDeployment: [{ id: 'dep-r2', properties: { deploymentId: 'dep-r2', state: 'Authorized', strategyVersionRef: 'sv-r2', allocationProposalRef: 'alloc-r2', riskAssessmentRef: 'ra-r2', approvalRef: 'ap-stale', configDigest: SHA_2 } }],
  });
  const readiness = await queries.InspectDeploymentReadiness({ deployment: { type: 'StrategyDeployment', id: 'dep-r2' } }, { objects: r2m7Graph.objects });
  assert.equal(readiness.approvalValid, false);
  // Updating portfolioRevision to match snapshot revision makes approvalValid true!
  r2m7Graph.find({ type: 'RiskApproval', id: 'ap-stale' }).properties.portfolioRevision = 'rev-2';
  const readinessOk = await queries.InspectDeploymentReadiness({ deployment: { type: 'StrategyDeployment', id: 'dep-r2' } }, { objects: r2m7Graph.objects });
  assert.equal(readinessOk.approvalValid, true);
  // Marking snapshot unreconciled flips approvalValid back to false!
  r2m7Graph.find({ type: 'PortfolioSnapshot', id: 'snap-r2' }).properties.reconciled = 'no';
  const readinessUnrec = await queries.InspectDeploymentReadiness({ deployment: { type: 'StrategyDeployment', id: 'dep-r2' } }, { objects: r2m7Graph.objects });
  assert.equal(readinessUnrec.approvalValid, false);

  // R2-M9 + R2-M16 + R2-M17: Budget currency mismatch, externalLeaseId receipt mismatch, and in-edit over-limit check.
  const r2BudgetGraph = makeGraph({
    Budget: [{ id: 'b-r2', properties: { budgetId: 'b-r2', currency: 'USD', limit: 100, committed: 80, spent: 10 } }],
    ComputeLease: [
      { id: 'lease-over', properties: { leaseId: 'lease-over', budgetRef: 'b-r2', state: 'Authorized' } },
      { id: 'lease-alloc', properties: { leaseId: 'lease-alloc', budgetRef: 'b-r2', state: 'Allocating', reservedAmount: 20 } },
      { id: 'lease-cur', properties: { leaseId: 'lease-cur', budgetRef: 'b-r2', state: 'Released', reservedAmount: 20 } },
    ],
    ExecutionReceipt: [
      { id: 'rcpt-ep-1', properties: { operationId: 'colab:AllocateCompute', externalId: 'gpu-t4-real', status: 'succeeded', payloadDigest: SHA_1, verifiedSource: 'colab:colab-cli/0.8.0' } },
    ],
  }, [
    { type: 'ComputeLeaseBudget', nav: 'budget', from: { type: 'ComputeLease', id: 'lease-over' }, to: { type: 'Budget', id: 'b-r2' } },
    { type: 'ComputeLeaseBudget', nav: 'budget', from: { type: 'ComputeLease', id: 'lease-alloc' }, to: { type: 'Budget', id: 'b-r2' } },
    { type: 'ComputeLeaseBudget', nav: 'budget', from: { type: 'ComputeLease', id: 'lease-cur' }, to: { type: 'Budget', id: 'b-r2' } },
  ]);
  // R2-M17: Over-limit reservation rejected inside ReserveComputeBudget handler (spent 10 + committed 80 + est 25 = 115 > 100).
  await assert.rejects(
    () => runHandler('ReserveComputeBudget', { lease: { type: 'ComputeLease', id: 'lease-over' }, estimatedAmount: 25 }, r2BudgetGraph),
    /exceeds the Budget limit/i,
  );
  // R2-M16: RecordComputeAllocated rejects externalLeaseId != receipt.externalId.
  await assert.rejects(
    () => runHandler('RecordComputeAllocated', { lease: { type: 'ComputeLease', id: 'lease-alloc' }, receipt: { type: 'ExecutionReceipt', id: 'rcpt-ep-1' }, externalLeaseId: 'gpu-t4-spoofed' }, r2BudgetGraph),
    /does not match verified receipt externalId/i,
  );
  // R2-M9: ReconcileComputeLease rejects mismatched currency ('EUR' vs 'USD') without creating UsageRecord or mutating Budget.
  await assert.rejects(
    () => runHandler('ReconcileComputeLease', { lease: { type: 'ComputeLease', id: 'lease-cur' }, usageId: 'u-eur', meteredQuantity: 1, unit: 'compute_unit', actualCost: 15, currency: 'EUR' }, r2BudgetGraph),
    /currency "EUR" does not match Budget currency "USD"/i,
  );
  assert.equal(r2BudgetGraph.find({ type: 'UsageRecord', id: 'u-eur' }), undefined);
  assert.equal(r2BudgetGraph.find({ type: 'Budget', id: 'b-r2' }).properties.spent, 10);

  // Minor #4: RecordComputeJob rejects unresolved explicit experimentRef.
  const r2JobGraph = makeGraph({
    ResearchEnvironmentInstance: [{ id: 'env-r2', properties: { environmentInstanceId: 'env-r2' } }],
    Budget: [{ id: 'b-r2', properties: { budgetId: 'b-r2' } }],
    ExecutionReceipt: [{ id: 'rcpt-j1', properties: { operationId: 'colab:SubmitComputeJob', externalId: 'ep:j1', status: 'accepted', payloadDigest: SHA_1, verifiedSource: 'colab:colab-cli/0.8.0' } }],
  });
  await assert.rejects(
    () => runHandler('RecordComputeJob', {
      jobId: 'job-bad-exp', title: 'Bad Exp Job', kind: 'training',
      envInstance: { type: 'ResearchEnvironmentInstance', id: 'env-r2' },
      capabilityRef: 'colab:SubmitComputeJob', budget: { type: 'Budget', id: 'b-r2' },
      inputDigest: SHA_1, externalJobId: 'ep:j1', status: 'accepted',
      receipt: { type: 'ExecutionReceipt', id: 'rcpt-j1' },
      experimentRef: 'exp-does-not-exist',
    }, r2JobGraph),
    /experimentRef "exp-does-not-exist" does not reference an existing Experiment/i,
  );

  // R3-M2: When caller (e.g. infrastructure-agent) lacks Research domain read grant (PermissionDenied/403),
  // RecordComputeJob preserves experimentRef on ComputeJob without weakening RBAC or dropping the job record!
  const permDeniedObjects = {
    ...r2JobGraph.objects,
    async read(ref) {
      if (ref.type === 'Experiment') throw Object.assign(new Error('Permission denied'), { name: 'PermissionDenied', status: 403 });
      return r2JobGraph.objects.read(ref);
    },
  };
  await runHandler('RecordComputeJob', {
    jobId: 'job-infra-cross-domain', title: 'Infra Job For Experiment', kind: 'training',
    envInstance: { type: 'ResearchEnvironmentInstance', id: 'env-r2' },
    capabilityRef: 'colab:SubmitComputeJob', budget: { type: 'Budget', id: 'b-r2' },
    inputDigest: SHA_1, externalJobId: 'ep:j1', status: 'accepted',
    receipt: { type: 'ExecutionReceipt', id: 'rcpt-j1' },
    experimentRef: 'exp-private-research-1',
  }, { objects: permDeniedObjects });
  assert.equal(r2JobGraph.find({ type: 'ComputeJob', id: 'job-infra-cross-domain' }).properties.experimentRef, 'exp-private-research-1');

  // R2-M10 & R3-M4 & R3-M5 & Minor #5: OpenAutomatedOperationalReview accepts deploymentRef (immutable StateLog binding),
  // preserves distinct receipt IDs (`rcpt:s1` vs `rcpt-s1`), and hashes long deployment IDs safely within 200 chars.
  const longPrefix = 'dep-' + 'x'.repeat(175);
  const longIdA = `${longPrefix}-alpha`;
  const longIdB = `${longPrefix}-beta`;
  const r2RevGraph = makeGraph({
    StrategyDeployment: [
      { id: longIdA, properties: { deploymentId: longIdA, state: 'Suspended', lastReceiptRef: 'rcpt-s1' } },
      { id: longIdB, properties: { deploymentId: longIdB, state: 'Suspended', lastReceiptRef: 'rcpt-s1' } },
    ],
  });
  await runHandler('OpenAutomatedOperationalReview', { deployment: { type: 'StrategyDeployment', id: longIdA }, trigger: 'Suspended', transitionId: 'rcpt-s1', reason: 'r' }, r2RevGraph);
  await runHandler('OpenAutomatedOperationalReview', { deployment: { type: 'StrategyDeployment', id: longIdB }, trigger: 'Suspended', transitionId: 'rcpt-s1', reason: 'r' }, r2RevGraph);
  await runHandler('OpenAutomatedOperationalReview', { deploymentRef: longIdA, trigger: 'Suspended', transitionId: 'rcpt:s1', reason: 'r' }, r2RevGraph);
  // Retrying earlier transitionId 'rcpt-s1' deduplicates cleanly to the first review without colliding with 'rcpt:s1'!
  await runHandler('OpenAutomatedOperationalReview', { deployment: { type: 'StrategyDeployment', id: longIdA }, trigger: 'Suspended', transitionId: 'rcpt-s1', reason: 'r' }, r2RevGraph);
  const createdReviews = r2RevGraph.byType.get('OperationalReview') ?? [];
  assert.equal(createdReviews.length, 3, 'distinct long deployment IDs and distinct rcpt-s1 vs rcpt:s1 produce 3 distinct reviews, retry deduplicates');
  for (const r of createdReviews) {
    assert.ok(r.ref.id.length <= 200, `reviewId ${r.ref.id} must stay <= 200 chars`);
  }

  // R2-M18 (Bell-LaPadula taint safety): PlanAddressesActiveDirectives & PlanApproverIsIndependent MUST query ONLY
  // unmarked active LearningDirectives (`where: { status: 'active', markings: [] }`) so cleared principals (`operator`)
  // never taint unmarked Study/ResearchPlanVersion writes with SEALED_HOLDOUT, while STILL blocking when a new unmarked
  // active directive was added after submission!
  const seenQueries = [];
  const r2PlanGraph = makeGraph({
    Study: [{ id: 'st-r2', properties: { studyId: 'st-r2', state: 'AwaitingPlanApproval', owner: 'research-agent' } }],
    ResearchPlanVersion: [{
      id: 'plan-r2',
      properties: {
        planVersionId: 'plan-r2', studyRef: 'st-r2', proposedBy: 'research-agent', approvalState: 'proposed',
        addressedDirectiveRefs: ['dir-public'], directiveComplianceRationale: 'Addressed public directive',
      },
    }],
    LearningDirective: [
      { id: 'dir-public', properties: { directiveId: 'dir-public', status: 'active', markings: [] } },
      { id: 'dir-sealed', properties: { directiveId: 'dir-sealed', status: 'active', markings: ['SEALED_HOLDOUT'] } },
    ],
  });
  const trackedObjects = {
    ...r2PlanGraph.objects,
    async query(q) {
      if (q.type === 'LearningDirective') seenQueries.push({ where: q.where, filter: q.filter });
      return r2PlanGraph.objects.query(q);
    },
  };
  assert.equal(
    await guards.PlanAddressesActiveDirectives({ addressedDirectiveRefs: ['dir-public'], directiveComplianceRationale: 'ok' }, { objects: trackedObjects }),
    true,
  );
  assert.equal(
    await guards.PlanApproverIsIndependent({ study: { type: 'Study', id: 'st-r2' }, plan: { type: 'ResearchPlanVersion', id: 'plan-r2' }, approver: 'operator' }, { objects: trackedObjects, principal: { actorOwner: 'actor-op' } }),
    true,
    'approver can approve plan without reading SEALED_HOLDOUT directives (Bell-LaPadula taint safety)',
  );
  assert.equal(seenQueries.length, 2);
  for (const q of seenQueries) {
    assert.deepEqual(q.where, { status: 'active' });
    assert.equal(q.filter?.op, 'all');
    assert.deepEqual(
      q.filter.predicates.map(p => p.predicate?.value).sort(),
      ['FOLD_VALIDATION', 'SEALED_HOLDOUT'],
    );
  }
  // Adding a NEW unmarked active directive after submission blocks ApproveResearchPlan!
  r2PlanGraph.byType.get('LearningDirective').push({ id: 'dir-public-new', ref: { type: 'LearningDirective', id: 'dir-public-new' }, revision: 1, properties: { directiveId: 'dir-public-new', status: 'active', markings: [] } });
  assert.equal(
    await guards.PlanApproverIsIndependent({ study: { type: 'Study', id: 'st-r2' }, plan: { type: 'ResearchPlanVersion', id: 'plan-r2' }, approver: 'operator' }, { objects: trackedObjects, principal: { actorOwner: 'actor-op' } }),
    false,
    'newly-added unmarked active LearningDirective blocks ApproveResearchPlan until addressed',
  );
});

// ============================================================================
// Round-2 Colab Launcher & Cancel Hardening (R2-M11..R2-M15) with real Python 3
// ============================================================================
test('Round-2 Colab hardening (R2-M11..R2-M15): active pointer isolation, spawn-failure cleanup, reuse digest check, jobId status isolation, real CancelComputeJob process kill & settlement', async () => {
  const workDir = mkdtempSync(join(tmpdir(), 'monday-py-r2-'));
  const remoteCwd = join(workDir, 'remote-content');
  mkdirSync(remoteCwd, { recursive: true });
  try {
    let kernelStatus = 'IDLE';
    const pyExec = async (_p, args) => {
      const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
      if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
      if (cmd === 'sessions') return { exitCode: 0, stdout: '[lease-r2] gpu-t4-r2 | Hardware: T4 | Shape: Standard | Variant: GPU\n', stderr: '' };
      if (cmd.startsWith('exec ')) {
        const filePath = args[args.indexOf('-f') + 1];
        try {
          const out = execFileSync('python3', [filePath], { cwd: remoteCwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
          return { exitCode: 0, stdout: out, stderr: '' };
        } catch (err) {
          if (typeof err.status !== 'number') throw err;
          return { exitCode: 0, stdout: String(err.stdout ?? ''), stderr: String(err.stderr ?? '') };
        }
      }
      if (cmd.startsWith('download ')) {
        const remoteRel = args[args.length - 2];
        const localDst = args[args.length - 1];
        const remoteFile = join(remoteCwd, remoteRel);
        if (!existsSync(remoteFile)) return { exitCode: 1, stdout: '', stderr: 'not found' };
        writeFileSync(localDst, readFileSync(remoteFile));
        return { exitCode: 0, stdout: `[colab] Downloaded '${remoteRel}'\n`, stderr: '' };
      }
      if (cmd === 'status -s lease-r2') {
        return { exitCode: 0, stdout: `[lease-r2] gpu-t4-r2 | Hardware: T4 | Shape: Standard | Variant: GPU | Status: ${kernelStatus}\n`, stderr: '' };
      }
      if (cmd === 'log -s lease-r2') return { exitCode: 0, stdout: '', stderr: '' };
      if (cmd === 'restart-kernel -s lease-r2') {
        kernelStatus = 'IDLE';
        return { exitCode: 0, stdout: '[colab] Kernel restarted.\n', stderr: '' };
      }
      return { exitCode: 1, stdout: '', stderr: `Unexpected: ${cmd}` };
    };
    const adapter = createColabComputeAdapter({ exec: pyExec, now: () => AT });

    // R2-M11: jobId === 'active' writes monday-jobs/active.json AND survives when a later job writes monday-jobs-state/active.json!
    const quickScript = join(workDir, 'quick.py');
    const quickBody = 'print("ok")\n';
    const quickDigest = sha256Hex(quickBody);
    writeFileSync(quickScript, quickBody);
    await adapter.SubmitComputeJob({ session: 'lease-r2', jobId: 'active', scriptPath: quickScript, scriptDigest: quickDigest, inputDigest: SHA_1 });
    for (let i = 0; i < 40; i += 1) {
      const f = join(remoteCwd, 'monday-jobs', 'active.json');
      if (existsSync(f) && JSON.parse(readFileSync(f, 'utf8')).status === 'succeeded') break;
      await delay(50);
    }
    await adapter.SubmitComputeJob({ session: 'lease-r2', jobId: 'job-after-active', scriptPath: quickScript, scriptDigest: quickDigest, inputDigest: SHA_1 });
    for (let i = 0; i < 40; i += 1) {
      const f = join(remoteCwd, 'monday-jobs', 'job-after-active.json');
      if (existsSync(f) && JSON.parse(readFileSync(f, 'utf8')).status === 'succeeded') break;
      await delay(50);
    }
    assert.equal(JSON.parse(readFileSync(join(remoteCwd, 'monday-jobs', 'active.json'), 'utf8')).jobId, 'active');
    assert.equal(JSON.parse(readFileSync(join(remoteCwd, 'monday-jobs-state', 'active.json'), 'utf8')).jobId, 'job-after-active');

    // R2-M13: Retrying SubmitComputeJob with same jobId but DIFFERENT inputDigest or scriptDigest MUST fail instead of reusing!
    await assert.rejects(
      () => adapter.SubmitComputeJob({ session: 'lease-r2', jobId: 'active', scriptPath: quickScript, scriptDigest: quickDigest, inputDigest: SHA_2 }),
      /Job active already exists.*different scriptDigest\/inputDigest/i,
    );

    // R2-M14: ReadComputeJobStatus with explicit jobId returns 'unknown' when session only reports another job!
    const otherStatus = await adapter.ReadComputeJobStatus({ session: 'lease-r2', jobId: 'job-never-submitted' });
    assert.equal(otherStatus.status, 'unknown');

    // R2-M12: Simulated subprocess.Popen failure persists status: 'failed' and clears active slot instead of leaving 'accepted'!
    const spawnFailExec = async (_p, args) => {
      const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
      if (cmd.startsWith('exec ')) {
        const filePath = args[args.indexOf('-f') + 1];
        const injected = readFileSync(filePath, 'utf8').replace(
          'subprocess.Popen(',
          '(_ for _ in ()).throw(OSError("simulated spawn failure")) if True else subprocess.Popen(',
        );
        writeFileSync(filePath, injected);
      }
      return pyExec(_p, args);
    };
    const failAdapter = createColabComputeAdapter({ exec: spawnFailExec, now: () => AT });
    await assert.rejects(
      () => failAdapter.SubmitComputeJob({ session: 'lease-r2', jobId: 'job-spawn-fail', scriptPath: quickScript, scriptDigest: quickDigest, inputDigest: SHA_1 }),
      /Python exception|launcher JSON/i,
    );
    const failedRec = JSON.parse(readFileSync(join(remoteCwd, 'monday-jobs', 'job-spawn-fail.json'), 'utf8'));
    assert.equal(failedRec.status, 'failed');
    const activeAfterFail = JSON.parse(readFileSync(join(remoteCwd, 'monday-jobs-state', 'active.json'), 'utf8'));
    assert.equal(activeAfterFail.status, 'failed');

    // R2-M15 + R3-M7: Real detached runner whose child job IGNORES SIGTERM is escalated to SIGKILL across the
    // process group and confirmed terminated before CancelComputeJob settles BOTH per-job and active records to 'canceled'!
    const sleepScript = join(workDir, 'sleep-sigterm-ignore.py');
    const sleepBody = 'import os, signal, time\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\nwith open("child_pid.txt", "w") as f: f.write(str(os.getpid()))\ntime.sleep(30)\n';
    const sleepDigest = sha256Hex(sleepBody);
    writeFileSync(sleepScript, sleepBody);
    kernelStatus = 'BUSY (exec(/tmp/sleep-sigterm-ignore.py))';
    const sleepSubmit = await adapter.SubmitComputeJob({
      session: 'lease-r2', jobId: 'job-cancel-live', scriptPath: sleepScript, scriptDigest: sleepDigest, inputDigest: SHA_3,
    });
    assert.equal(sleepSubmit.status, 'accepted');
    let runnerPid;
    let childPid;
    for (let i = 0; i < 60; i += 1) {
      const f = join(remoteCwd, 'monday-jobs', 'job-cancel-live.json');
      const cf = join(remoteCwd, 'child_pid.txt');
      if (existsSync(f) && existsSync(cf)) {
        const st = JSON.parse(readFileSync(f, 'utf8'));
        const cp = Number(readFileSync(cf, 'utf8').trim());
        if (st.pid && Number.isInteger(cp) && cp > 0) {
          runnerPid = st.pid;
          childPid = cp;
          break;
        }
      }
      await delay(50);
    }
    assert.ok(Number.isInteger(runnerPid) && runnerPid > 0, 'detached runner recorded live PID');
    assert.ok(Number.isInteger(childPid) && childPid > 0, 'SIGTERM-ignoring child job started and recorded PID');

    const liveCancelRes = await adapter.CancelComputeJob({ session: 'lease-r2', jobId: 'job-cancel-live' });
    assert.equal(liveCancelRes.receipt.status, 'canceled');
    const settledJob = JSON.parse(readFileSync(join(remoteCwd, 'monday-jobs', 'job-cancel-live.json'), 'utf8'));
    const settledActive = JSON.parse(readFileSync(join(remoteCwd, 'monday-jobs-state', 'active.json'), 'utf8'));
    assert.equal(settledJob.status, 'canceled');
    assert.equal(settledActive.status, 'canceled');
    const postCancelRead = await adapter.ReadComputeJobStatus({ session: 'lease-r2', jobId: 'job-cancel-live' });
    assert.equal(postCancelRead.status, 'canceled');
    let runnerAlive = false;
    try { process.kill(runnerPid, 0); runnerAlive = true; } catch { runnerAlive = false; }
    let childAlive = false;
    try { process.kill(childPid, 0); childAlive = true; } catch { childAlive = false; }
    assert.equal(runnerAlive, false, 'detached runner process was terminated by CancelComputeJob');
    assert.equal(childAlive, false, 'SIGTERM-ignoring child job process was terminated via process-group SIGKILL');
  } finally {
    rmSync(workDir, { recursive: true, force: true });
  }
});
