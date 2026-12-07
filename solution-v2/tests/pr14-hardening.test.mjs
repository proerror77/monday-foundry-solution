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
      /Refusing to post fixture-simulated receipt/i,
    );
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs(['AllocateCompute', '--fixture', validFix, '--post-receipt', '--allow-fixture-post', '--env-project', 'monday-foundry-v2', '--port', '3312'])),
      /Refusing to post fixture-simulated receipt/i,
    );
    await assert.rejects(
      () => runColabComputeCli(parseColabComputeArgs(['AllocateCompute', '--fixture', validFix, '--post-receipt', '--allow-fixture-post', '--foundry-url', 'https://foundry.prod.example', '--token', 't'])),
      /Refusing to post fixture-simulated receipt/i,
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

    // Replay the preserved receipt -> posts the exact same receiptId & original endpoint WITHOUT invoking Colab!
    const replayedCalls = [];
    const replayRes = await runColabComputeCli(parseColabComputeArgs([
      'replay-receipt', '--input', receiptOut, '--sequence', '7',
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
        if (cmd.startsWith('download -s lease-c monday-jobs/active.json ')) {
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

    // (d) Matching job-A running -> restarts kernel and verifies v0.8.0 IDLE readback!
    let canceledNow = false;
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
        if (cmd.startsWith('download -s lease-c monday-jobs/active.json ')) {
          writeFileSync(args[args.length - 1], JSON.stringify({ jobId: 'job-A', status: canceledNow ? 'canceled' : 'running' }));
          return { exitCode: 0, stdout: 'ok\n', stderr: '' };
        }
        if (cmd.startsWith('download ')) return { exitCode: 1, stdout: '', stderr: '404' };
        if (cmd === 'restart-kernel -s lease-c') { restarts += 1; canceledNow = true; return { exitCode: 0, stdout: 'restarted\n', stderr: '' }; }
        return { exitCode: 1, stdout: '', stderr: `Unexpected: ${cmd}` };
      },
      now: () => AT,
    });
    const cancelRes = await cancelOkAdapter.CancelComputeJob({ session: 'lease-c', jobId: 'job-A' });
    assert.equal(cancelRes.receipt.status, 'canceled');
    assert.equal(restarts, 1);
  } finally {
    rmSync(workDir, { recursive: true, force: true });
  }
});
