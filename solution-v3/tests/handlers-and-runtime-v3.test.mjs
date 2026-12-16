// MondayV3 runtime behavior tests against the ACTUAL built zero-import `package/implementation.mjs`,
// real `@mdn-foundry/engine` object validators & timeSeries window math, and Contract 4 seam projections.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { digest as engineDigest } from '@mdn-foundry/engine/packages/core/identity.js';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { timeSeriesWindows } from '@mdn-foundry/engine/packages/ontology/time-series.js';
import { projectAccountLedgerProjection, projectExecutionQualityRollup, sha256Canonical } from '../integrations/seam-v3.mjs';
import { document } from '../ontology/index.mjs';
import { edits, guards, queries, register } from '../package/implementation.mjs';

const model = new Ontology(document);
const SHA_A = 'a'.repeat(64);
const SHA_B = 'b'.repeat(64);
const FUTURE = '2099-01-01T00:00:00.000Z';
const PAST = '2020-01-01T00:00:00.000Z';

function mockGraph(initialRecords = {}, initialLinks = {}) {
  const records = new Map(Object.entries(initialRecords).map(([k, v]) => [k, structuredClone(v)]));
  const links = new Map(Object.entries(initialLinks).map(([k, v]) => [k, structuredClone(v)]));
  const createdLinks = [];
  const removedLinks = [];

  const api = {
    async read(ref) {
      const hit = records.get(`${ref.type}:${ref.id}`);
      if (!hit) throw Object.assign(new Error(`Not found: ${ref.type}:${ref.id}`), { status: 404 });
      return { ref, revision: hit.revision ?? 1, properties: hit.properties ?? hit };
    },
    async follow(ref, nav) {
      return (links.get(`${ref.type}:${ref.id}:${nav}`) ?? []).map((item) => (item.ref ? item : { ref: { type: item.type, id: item.id }, properties: item.properties }));
    },
    async query({ type, where = {}, limit = 50, cursor }) {
      const targetTypes = new Set(model.concreteTypes(type));
      const allItems = [];
      for (const [key, val] of records.entries()) {
        const idx = key.indexOf(':');
        const objType = key.slice(0, idx);
        const objId = key.slice(idx + 1);
        if (!targetTypes.has(objType)) continue;
        const rawProps = val.properties ?? val;
        // Map interface aliases back to concrete properties when querying by Interface!
        const viewProps = model.interfaces.has(type)
          ? Object.fromEntries(
              Object.entries(model.object(objType).interfaces[type]?.properties ?? {})
                .map(([alias, local]) => [alias, rawProps[local]]),
            )
          : rawProps;
        const ok = Object.entries(where).every(([k, expected]) => (
          Array.isArray(expected)
            ? JSON.stringify(viewProps[k]) === JSON.stringify(expected)
            : viewProps[k] === expected
        ));
        if (ok) {
          allItems.push({ ref: { type: objType, id: objId }, revision: val.revision ?? 1, properties: viewProps });
        }
      }
      const start = cursor ? Number(cursor) : 0;
      const slice = allItems.slice(start, start + limit);
      const nextCursor = start + limit < allItems.length ? String(start + limit) : undefined;
      return { items: slice, ...(nextCursor ? { cursor: nextCursor } : {}) };
    },
    async create(ref, properties) {
      records.set(`${ref.type}:${ref.id}`, { revision: 1, properties: structuredClone(properties) });
    },
    async edit(ref, revision, patch) {
      const cur = records.get(`${ref.type}:${ref.id}`);
      if (!cur) throw new Error(`Missing ${ref.type}:${ref.id}`);
      const nextProps = { ...(cur.properties ?? cur), ...patch };
      records.set(`${ref.type}:${ref.id}`, { revision: revision + 1, properties: nextProps });
    },
    async link(edge) {
      createdLinks.push(edge);
      const nav = model.links.get(edge.type)?.from?.name;
      if (nav) {
        const key = `${edge.from.type}:${edge.from.id}:${nav}`;
        const list = links.get(key) ?? [];
        list.push({ ref: edge.to });
        links.set(key, list);
      }
    },
    async unlink(edge) {
      removedLinks.push(edge);
      const nav = model.links.get(edge.type)?.from?.name;
      if (nav) {
        const key = `${edge.from.type}:${edge.from.id}:${nav}`;
        const list = (links.get(key) ?? []).filter((item) => item.ref.id !== edge.to.id);
        links.set(key, list);
      }
    },
  };

  return {
    objects: api,
    context: (owner = 'operator') => ({
      principal: { owner },
      objects: api,
      async edit(resultRef, fn) {
        assert.ok(resultRef && typeof resultRef.type === 'string' && typeof resultRef.id === 'string', 'context.edit requires valid objectRef as first arg');
        await fn(api);
        return resultRef;
      },
    }),
    records,
    createdLinks,
    removedLinks,
  };
}

test('Built zero-import bundle registers all handlers with scenarioEvaluation=true on read-only analytics', () => {
  const { handlers } = register();
  for (const name of [
    'InspectDeploymentReadiness', 'InspectObservableFreshness', 'InspectEvidenceLineage',
    'InspectProcessBottlenecks', 'InspectDataWindow', 'SimulateOpportunitySensitivity',
    'MatchTradingDecision', 'EvaluateTradingDecisionOutcome',
  ]) {
    assert.equal(handlers.get(name)?.scenarioEvaluation, true, `${name} must support Foundry Scenario evaluation`);
  }
});

test('Submission guards pass valid inputs and fail closed on violations (positive + negative coverage)', async () => {
  const g = mockGraph({
    'Opportunity:src:opp:1': { opportunityId: 'src:opp:1', title: 'Opp 1', costCoverage: 'partial', executable: false },
    'DatasetVersion:src:dv:1': { snapshotId: 'src:dv:1' },
    'ValidationSplit:gov:split:holdout': {
      splitId: 'gov:split:holdout',
      datasetVersionRef: 'src:dv:1',
      role: 'holdout',
      frozen: true,
      rangeFrom: '2026-11-01T00:00:00Z',
      rangeTo: '2026-11-30T23:59:59Z',
    },
    'LearningDirective:gov:dir:active': {
      directiveId: 'gov:dir:active',
      status: 'active',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'LearningDirective:gov:dir:holdout': {
      directiveId: 'gov:dir:holdout',
      status: 'active',
      markings: ['SEALED_HOLDOUT'],
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    },
    'Budget:gov:budget:1': { budgetId: 'gov:budget:1', limitAmount: 1000, reservedAmount: 600 },
    'ComputeLease:gov:lease:ok': { leaseId: 'gov:lease:ok', budgetRef: 'gov:budget:1', estimatedCost: 300 },
    'ComputeLease:gov:lease:over': { leaseId: 'gov:lease:over', budgetRef: 'gov:budget:1', estimatedCost: 500 },
    'PortfolioSnapshot:ledger:snap:1': {
      snapshotId: 'ledger:snap:1',
      portfolioRef: 'src:portfolio:main',
      revision: 'ledger-seq:42',
      reconciliationStatus: 'reconciled',
    },
    'AllocationProposal:gov:prop:1': {
      proposalId: 'gov:prop:1',
      portfolioRef: 'src:portfolio:main',
      amount: 10000,
      state: 'Approved',
    },
    'RiskAssessment:gov:assess:1': {
      assessmentId: 'gov:assess:1',
      portfolioSnapshotRef: 'ledger:snap:1',
      strategyVersionRef: 'src:ver:1',
      allocationProposalRef: 'gov:prop:1',
      result: 'pass',
      validUntil: FUTURE,
    },
    'RiskApproval:gov:app:valid': {
      approvalId: 'gov:app:valid',
      assessmentRef: 'gov:assess:1',
      approver: 'risk-reviewer',
      portfolioRevision: 'ledger-seq:42',
      deploymentDigest: SHA_A,
      amount: 10000,
      validUntil: FUTURE,
    },
    'RiskApproval:gov:app:self': {
      approvalId: 'gov:app:self',
      assessmentRef: 'gov:assess:1',
      approver: 'strategy-ops',
      portfolioRevision: 'ledger-seq:42',
      deploymentDigest: SHA_A,
      amount: 10000,
      validUntil: FUTURE,
    },
    'StrategyDeployment:gov:dep:1': {
      deploymentId: 'gov:dep:1',
      strategyVersionRef: 'src:ver:1',
      targetPortfolioRef: 'src:portfolio:main',
      allocationProposalRef: 'gov:prop:1',
      configDigest: SHA_A,
      requestedBy: 'strategy-ops',
      state: 'AwaitingApproval',
      desiredState: 'active',
      observedState: 'unknown',
    },
    'AllocationProposal:gov:prop:small': {
      proposalId: 'gov:prop:small',
      portfolioRef: 'src:portfolio:main',
      amount: 100,
      state: 'Approved',
    },
    'RiskAssessment:gov:assess:wrong-prop': {
      assessmentId: 'gov:assess:wrong-prop',
      portfolioSnapshotRef: 'ledger:snap:1',
      strategyVersionRef: 'src:ver:1',
      allocationProposalRef: 'gov:prop:small',
      result: 'pass',
      validUntil: FUTURE,
    },
    'RiskApproval:gov:app:wrong-prop': {
      approvalId: 'gov:app:wrong-prop',
      assessmentRef: 'gov:assess:wrong-prop',
      approver: 'risk-reviewer',
      portfolioRevision: 'ledger-seq:42',
      deploymentDigest: SHA_A,
      amount: 100,
      validUntil: FUTURE,
    },
  });

  // 1. CanOpenOperationalReview
  assert.equal(await guards.CanOpenOperationalReview({ reviewId: 'gov:rev:1', target: { type: 'Opportunity', id: 'src:opp:1' } }, { objects: g.objects }), true);
  assert.equal(await guards.CanOpenOperationalReview({ reviewId: 'src:rev:1', target: { type: 'Opportunity', id: 'src:opp:1' } }, { objects: g.objects }), false);
  assert.equal(await guards.CanOpenOperationalReview({ reviewId: 'gov:rev:2', target: { type: 'Order', id: 'src:ord:1' } }, { objects: g.objects }), false);

  // 2. ExposureRespectsHoldout
  assert.equal(await guards.ExposureRespectsHoldout({
    datasetVersion: { type: 'DatasetVersion', id: 'src:dv:1' },
    rangeFrom: '2026-11-10T00:00:00Z',
    rangeTo: '2026-11-20T00:00:00Z',
    purpose: 'train',
  }, { objects: g.objects }), false);
  assert.equal(await guards.ExposureRespectsHoldout({
    datasetVersion: { type: 'DatasetVersion', id: 'src:dv:1' },
    rangeFrom: '2026-09-01T00:00:00Z',
    rangeTo: '2026-10-01T00:00:00Z',
    purpose: 'train',
  }, { objects: g.objects }), true);

  // 3. PlanAddressesActiveDirectives
  assert.equal(await guards.PlanAddressesActiveDirectives({ addressedDirectiveRefs: [] }, { objects: g.objects }), false);
  assert.equal(await guards.PlanAddressesActiveDirectives({ addressedDirectiveRefs: ['gov:dir:active'] }, { objects: g.objects }), true);

  // 4. DeploymentApprovalIsIndependent (four-eyes!)
  assert.equal(await guards.DeploymentApprovalIsIndependent(
    { deployment: { type: 'StrategyDeployment', id: 'gov:dep:1' }, approval: { type: 'RiskApproval', id: 'gov:app:valid' } },
    { objects: g.objects, principal: { owner: 'risk-reviewer' } },
  ), true);
  assert.equal(await guards.DeploymentApprovalIsIndependent(
    { deployment: { type: 'StrategyDeployment', id: 'gov:dep:1' }, approval: { type: 'RiskApproval', id: 'gov:app:self' } },
    { objects: g.objects, principal: { owner: 'strategy-ops' } },
  ), false);
  // Rejects approval referencing a DIFFERENT approved AllocationProposal!
  assert.equal(await guards.DeploymentApprovalIsIndependent(
    { deployment: { type: 'StrategyDeployment', id: 'gov:dep:1' }, approval: { type: 'RiskApproval', id: 'gov:app:wrong-prop' } },
    { objects: g.objects, principal: { owner: 'risk-reviewer' } },
  ), false);

  // 5. ExecutionReceiptIsVerified
  assert.equal(await guards.ExecutionReceiptIsVerified({ receiptId: 'rcpt:host:1', operationId: 'monday-executor:ActivateStrategy', payloadDigest: SHA_A }), true);
  assert.equal(await guards.ExecutionReceiptIsVerified({ receiptId: 'rcpt:host:2', operationId: 'governance:fake', payloadDigest: SHA_A }), false);
  assert.equal(await guards.ExecutionReceiptIsVerified({ receiptId: 'src:bad:1', operationId: 'monday-executor:ActivateStrategy', payloadDigest: SHA_A }), false);

  // 6. ComputeLeaseFitsBudget
  assert.equal(await guards.ComputeLeaseFitsBudget({ lease: { type: 'ComputeLease', id: 'gov:lease:ok' } }, { objects: g.objects }), true);
  assert.equal(await guards.ComputeLeaseFitsBudget({ lease: { type: 'ComputeLease', id: 'gov:lease:over' } }, { objects: g.objects }), false);

  // 7. Wire-compatible RecordDeploymentActivated without toState copies receipt.observedAt exactly
  const receiptAt = '2026-12-16T08:30:45.123Z';
  const gDep = mockGraph({
    'StrategyDeployment:gov:dep:wire': {
      deploymentId: 'gov:dep:wire',
      title: 'Wire Deployment',
      strategyVersionRef: 'src:sv:1',
      targetPortfolioRef: 'src:port:1',
      targetRuntimeDeploymentRef: 'rt:1',
      environment: 'shadow',
      desiredState: 'active',
      observedState: 'unknown',
      configDigest: SHA_A,
      requestedBy: 'strategy-ops',
      state: 'Activating',
    },
    'ExecutionReceipt:rcpt:wire:1': {
      receiptId: 'rcpt:wire:1',
      title: 'Host Receipt',
      operationId: 'monday-executor:ActivateStrategy',
      externalId: 'monday:v2:abc',
      providerRef: 'monday-runtime',
      status: 'activated',
      sequence: 1,
      observedAt: receiptAt,
      payloadDigest: SHA_B,
      verifiedSource: 'monday-executor',
    },
  });
  await edits.RecordDeploymentActivated(
    {
      deployment: { type: 'StrategyDeployment', id: 'gov:dep:wire' },
      receipt: { type: 'ExecutionReceipt', id: 'rcpt:wire:1' },
      externalDeploymentId: 'monday:v2:abc',
    },
    gDep.context('strategy-deployment-agent'),
  );
  const depAfter = await gDep.objects.read({ type: 'StrategyDeployment', id: 'gov:dep:wire' });
  assert.equal(depAfter.properties.state, 'Active');
  assert.equal(depAfter.properties.observedState, 'active');
  assert.equal(depAfter.properties.observedAt, receiptAt);
  assert.equal(depAfter.properties.externalDeploymentId, 'monday:v2:abc');
  assert.equal(depAfter.properties.lastReceiptRef, 'rcpt:wire:1');

  // 8. Replacing StrategyDeploymentLastReceipt on subsequent suspension unlinks prior receipt edge first!
  const suspendAt = '2026-12-16T09:00:00.000Z';
  gDep.records.set('ExecutionReceipt:rcpt:wire:2', {
    revision: 1,
    properties: {
      receiptId: 'rcpt:wire:2',
      title: 'Host Suspend Receipt',
      operationId: 'monday-executor:SuspendStrategy',
      externalId: 'monday:v2:abc',
      providerRef: 'monday-runtime',
      status: 'suspended',
      sequence: 2,
      observedAt: suspendAt,
      payloadDigest: SHA_A,
      verifiedSource: 'monday-executor',
    },
  });
  await edits.RecordDeploymentSuspended(
    {
      deployment: { type: 'StrategyDeployment', id: 'gov:dep:wire' },
      receipt: { type: 'ExecutionReceipt', id: 'rcpt:wire:2' },
    },
    gDep.context('strategy-deployment-agent'),
  );
  assert.equal(gDep.removedLinks.length, 1);
  assert.equal(gDep.removedLinks[0].to.id, 'rcpt:wire:1');
  const lastReceipts = await gDep.objects.follow({ type: 'StrategyDeployment', id: 'gov:dep:wire' }, 'lastReceipt');
  assert.deepEqual(lastReceipts.map((r) => r.ref.id), ['rcpt:wire:2']);

  // 9. Pagination beyond page 1 (>100 active LearningDirectives) is enforced by PlanAddressesActiveDirectives!
  const manyDirectives = {};
  const allDirIds = [];
  for (let i = 0; i < 125; i += 1) {
    const id = `gov:dir:page-${String(i).padStart(3, '0')}`;
    allDirIds.push(id);
    manyDirectives[`LearningDirective:${id}`] = {
      directiveId: id,
      status: 'active',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    };
  }
  const gPaged = mockGraph(manyDirectives);
  assert.equal(await guards.PlanAddressesActiveDirectives({ addressedDirectiveRefs: allDirIds.slice(0, 100) }, { objects: gPaged.objects }), false);
  assert.equal(await guards.PlanAddressesActiveDirectives({ addressedDirectiveRefs: allDirIds }, { objects: gPaged.objects }), true);
});

test('Polymorphic Interface queries, OpenOperationalReview, native Reservation accounting, and DecisionLoop close cleanly', async () => {
  const g = mockGraph({
    'MarketObservation:src:mo:1': {
      observationId: 'src:mo:1',
      eventAt: '2026-12-16T07:00:00Z',
      knownAt: '2026-12-16T07:00:01Z',
      evidenceDigest: SHA_A,
      sourceSystem: 'binance-ws',
    },
    'RiskObservation:src:ro:1': {
      observationId: 'src:ro:1',
      observedAt: '2026-12-15T00:00:00Z',
      sourceSystem: 'rust-sentinel',
    },
    'Opportunity:src:opp:1': {
      opportunityId: 'src:opp:1',
      opportunityFamily: 'cex_dex',
      estimatedEdgeBps: 12.5,
      estimatedCostBps: 8.0,
      costCoverage: 'partial',
      executable: false,
      evidenceDigest: SHA_A,
      knownAt: '2026-12-16T07:00:05Z',
    },
    'Budget:gov:b:1': { budgetId: 'gov:b:1', limitAmount: 1000, reservedAmount: 200 },
    'ComputeLease:gov:l:1': { leaseId: 'gov:l:1', budgetRef: 'gov:b:1', estimatedCost: 150, state: 'Authorized' },
    'DecisionLog:dec:1': {
      id: 'dec:1',
      name: 'Promote Strategy B Shadow',
      state: 'ready_for_review',
      judgment: {
        reason: 'Out-of-sample Sharpe > 1.5 after costs',
        alternative: 'Keep Python runner only',
        rejectedBecause: 'Rust parity verified',
        expectedMetrics: { minMeanNetBps: 2.0, maxDrawdownPct: 5.0 },
      },
    },
    'DecisionObservation:obs:1': {
      id: 'obs:1',
      decisionId: 'dec:1',
      observedAt: '2026-12-16T07:00:00Z',
      evidence: 'live_readonly',
      metrics: { meanNetBps: 3.4, maxDrawdownPct: 2.1 },
    },
  });

  // Interface query: InspectObservableFreshness spans MarketObservation + RiskObservation + DecisionObservation
  const freshness = await queries.InspectObservableFreshness(
    { asOf: '2026-12-16T07:05:00Z', maxAgeSeconds: 600 },
    { objects: g.objects },
  );
  assert.equal(freshness.totalObserved, 3);
  assert.equal(freshness.freshCount, 2);
  assert.equal(freshness.staleCount, 1);

  // Interface query: InspectEvidenceLineage spans MarketObservation + Opportunity
  const lineage = await queries.InspectEvidenceLineage({ digest: SHA_A }, { objects: g.objects });
  assert.equal(lineage.matchCount, 2);

  // Counterfactual sensitivity stress
  const stress = await queries.SimulateOpportunitySensitivity(
    { opportunity: { type: 'Opportunity', id: 'src:opp:1' }, costMultiplier: 2.0, extraSlippageBps: 1.0 },
    { objects: g.objects },
  );
  assert.equal(stress.baselineNetBps, 4.5);
  assert.equal(stress.stressedNetBps, -4.5);
  assert.equal(stress.flippedSign, true);
  assert.equal(stress.executable, false);

  // Polymorphic Reviewable action
  await edits.OpenOperationalReview(
    { reviewId: 'gov:rev:opp1', target: { type: 'Opportunity', id: 'src:opp:1' }, reason: 'Partial cost check' },
    g.context('market-intelligence-agent'),
  );
  assert.equal(g.records.get('OperationalReview:gov:rev:opp1').properties.opportunityRef, 'src:opp:1');
  assert.ok(g.createdLinks.some((e) => e.type === 'OperationalReviewOpportunity'));

  // Compute budget reservation Hold -> Commit -> Release
  await edits.HoldComputeBudgetReservation({ lease: { type: 'ComputeLease', id: 'gov:l:1' } }, g.context());
  assert.equal(g.records.get('Budget:gov:b:1').properties.reservedAmount, 350);
  assert.equal(g.records.get('ComputeLease:gov:l:1').properties.state, 'BudgetReserved');
  await edits.CommitComputeBudgetReservation({ lease: { type: 'ComputeLease', id: 'gov:l:1' } }, g.context());
  assert.equal(g.records.get('ComputeLease:gov:l:1').properties.state, 'Allocated');
  await edits.ReleaseComputeBudgetReservation({ lease: { type: 'ComputeLease', id: 'gov:l:1' } }, g.context());
  assert.equal(g.records.get('Budget:gov:b:1').properties.reservedAmount, 200);
  assert.equal(g.records.get('ComputeLease:gov:l:1').properties.state, 'Released');

  // Native DecisionPolicy match + evaluate + ConfirmTradingDecisionOutcome
  const matched = await queries.MatchTradingDecision({
    policy: 'StrategyPromotionDecisionLoop',
    review: { id: 'scen-1', objects: [{ type: 'StrategyDeployment', id: 'gov:dep:1' }] },
  });
  assert.equal(matched.matched, true);
  const evalResult = await queries.EvaluateTradingDecisionOutcome({
    decision: g.records.get('DecisionLog:dec:1'),
    observation: g.records.get('DecisionObservation:obs:1'),
  });
  assert.equal(evalResult.assessment, 'supported');

  assert.equal(await guards.DecisionOutcomeIsVerifiable(
    { decision: { type: 'DecisionLog', id: 'dec:1' }, observation: { type: 'DecisionObservation', id: 'obs:1' } },
    { objects: g.objects },
  ), true);

  await edits.ConfirmTradingDecisionOutcome({
    decision: { type: 'DecisionLog', id: 'dec:1' },
    revision: 1,
    observation: { type: 'DecisionObservation', id: 'obs:1' },
    assessment: 'supported',
    lesson: 'Rust shadow parity held under live spreads',
    appliesWhen: 'CEX passive wick strategies on Bybit/Binance',
  }, g.context('independent-evaluator'));
  assert.equal(g.records.get('DecisionLog:dec:1').properties.state, 'verified');
  assert.equal(g.records.get('DecisionLog:dec:1').properties.outcome.assessment, 'supported');
  // Exact SHA-256 parity with @mdn-foundry/engine `digest(observation.properties)` for DecisionLoopEngine.verifyPriorLesson!
  const obsAfter = await g.objects.read({ type: 'DecisionObservation', id: 'obs:1' });
  assert.equal(
    g.records.get('DecisionLog:dec:1').properties.outcome.observationDigest,
    engineDigest(obsAfter.properties),
  );

  // Per-target Automate review IDs do not collapse two distinct mismatched objects, while staying idempotent per target!
  g.records.set('Position:ledger:pos:2', { revision: 1, properties: { positionId: 'ledger:pos:2', reconciliationStatus: 'mismatch' } });
  const r1 = await edits.OpenOperationalReview({
    reviewId: 'auto-review:reconciliation-mismatch:',
    target: { type: 'Opportunity', id: 'src:opp:1' },
    reason: 'Mismatch 1',
  }, g.context('trading-operations-agent'));
  const r2 = await edits.OpenOperationalReview({
    reviewId: 'auto-review:reconciliation-mismatch:',
    target: { type: 'Position', id: 'ledger:pos:2' },
    reason: 'Mismatch 2',
  }, g.context('trading-operations-agent'));
  assert.notEqual(r1.id, r2.id);
  assert.equal(r1.id, 'auto-review:reconciliation-mismatch:Opportunity:src:opp:1');
  assert.equal(r2.id, 'auto-review:reconciliation-mismatch:Position:ledger:pos:2');

  // UpdateOpportunityCostAssumption updates costBreakdown, estimatedCostBps, and costCoverage atomically
  // so SimulateOpportunitySensitivity reflects the counterfactual immediately!
  await edits.UpdateOpportunityCostAssumption({
    opportunity: { type: 'Opportunity', id: 'src:opp:1' },
    expectedRevision: 1,
    venueFeeBps: 5,
    networkFeeBps: 3,
    slippageBps: 10,
    totalCostBps: 18,
    coverage: 'complete',
  }, g.context('market-intelligence-agent'));
  const oppAfterCost = await g.objects.read({ type: 'Opportunity', id: 'src:opp:1' });
  assert.equal(oppAfterCost.properties.estimatedCostBps, 18);
  assert.equal(oppAfterCost.properties.costCoverage, 'complete');
  const simAfter = await queries.SimulateOpportunitySensitivity({ opportunity: { type: 'Opportunity', id: 'src:opp:1' }, costMultiplier: 1.0 }, { objects: g.objects });
  assert.equal(simAfter.baselineCostBps, 18);
  assert.equal(simAfter.costCoverage, 'complete');
  assert.equal(simAfter.baselineNetBps, -5.5);
  assert.equal(simAfter.remainsPositive, false);
});

test('Contract 4 payloads project into MondayV3 records passing strict engine objectValidators + native TimeSeries windows', () => {
  // 1. Contract 4 execution_quality_rollup.v1
  const rollupBody = {
    schema_version: 'monday.execution_quality_rollup.v1',
    deployment_id: 'gov:dep:strat-b',
    portfolio_id: 'src:portfolio:crypto-perp',
    strategy_version_id: 'src:ver:strat-b-v2',
    environment: 'SHADOW',
    window_start: '2026-12-16T00:00:00Z',
    window_end: '2026-12-16T01:00:00Z',
    trade_count: 14,
    mean_net_bps: 4.2,
    max_drawdown_pct: 1.1,
    realized_half_spread_p50_bps: 1.8,
    realized_half_spread_p90_bps: 3.1,
    evaluated_armed_signals: 40,
    missed_deep_wicks_count: 3,
    fill_selectivity_gap_bps: -0.6,
    questdb_table_ref: 'monday_exec_rollups_v1',
    fill_markouts_bps: { sample_count: 14, m0s: '0', m1s: '1.1', m2s: '1.9', m4s: '2.4', m8s: '3.0', m16s: '3.5' },
    feed_validity_transitions: { valid_transitions: 120, stale_transitions: 1, crossed_transitions: 0, cancel_all_triggers: 0 },
    oms_reject_escalation: { expected_rejects: 2, fatal_rejects: 0 },
  };
  const rollupPayload = { ...rollupBody, payload_digest: sha256Canonical(rollupBody) };
  const v3Rollup = projectExecutionQualityRollup(rollupPayload);
  model.objectValidators.get('ExecutionQualityRollup').parse(v3Rollup);

  // Tampered digest fails closed
  assert.throws(() => projectExecutionQualityRollup({ ...rollupPayload, trade_count: 999 }), /payload_digest mismatch/);

  // 2. Contract 4 account_ledger_projection.v1
  const ledgerBody = {
    schema_version: 'monday.account_ledger_projection.v1',
    projected_at: '2026-12-16T01:00:00Z',
    hot_path_foundry_calls_forbidden: true,
    ledger_sequence: 108,
    strategy_version_id: 'src:ver:strat-b-v2',
    account_id: 'acct-bybit-1',
    venue_id: 'bybit-linear',
    portfolio_id: 'crypto-perp',
    account_mode: 'SHADOW',
    positions: [{
      symbol: 'BTCUSDT',
      venue_symbol: 'BTCUSDT',
      exact_decimal_qty: '0.25',
      vwap_price: '95000.5',
      realized_pnl_usd: '120.25',
      unrealized_pnl_usd: '-15.5',
      updated_at: '2026-12-16T01:00:00Z',
    }],
    open_orders: [{
      order_id: 'ord-77',
      client_order_id: 'cid-77',
      symbol: 'BTCUSDT',
      side: 'Buy',
      order_type: 'Limit',
      tif: 'PostOnly',
      reduce_only: false,
      limit_price: '94500',
      original_qty: '0.1',
      filled_qty: '0.02',
      remaining_qty: '0.08',
      state: 'PartiallyFilled',
    }],
    reconciliation: { exchange_reconciled: true, mismatch_count: 0, last_reconciled_at: '2026-12-16T01:00:00Z' },
    monday_v2_refs: {
      execution_venue_ref: 'src:venue:bybit-linear',
      trading_account_ref: 'src:account:bybit-linear:acct-bybit-1',
      strategy_version_ref: 'src:ver:strat-b-v2',
      portfolio_ref: 'src:portfolio:crypto-perp',
    },
  };
  const ledgerPayload = { ...ledgerBody, payload_digest: sha256Canonical(ledgerBody) };
  const projected = projectAccountLedgerProjection(ledgerPayload);
  model.objectValidators.get('TradingAccount').parse(projected.tradingAccount);
  model.objectValidators.get('PortfolioSnapshot').parse(projected.portfolioSnapshot);
  model.objectValidators.get('Position').parse(projected.positions[0]);
  model.objectValidators.get('Order').parse(projected.openOrders[0]);

  // Same external order_id on two different venues/accounts produces DISTINCT collision-resistant Order PKs!
  const otherVenueBody = {
    ...ledgerBody,
    venue_id: 'binance-futures',
    account_id: 'acct-binance-1',
    monday_v2_refs: {
      ...ledgerBody.monday_v2_refs,
      execution_venue_ref: 'src:venue:binance-futures',
      trading_account_ref: 'src:account:binance-futures:acct-binance-1',
    },
  };
  const otherProjected = projectAccountLedgerProjection({ ...otherVenueBody, payload_digest: sha256Canonical(otherVenueBody) });
  assert.notEqual(projected.openOrders[0].orderId, otherProjected.openOrders[0].orderId);
  assert.notEqual(projected.positions[0].positionId, otherProjected.positions[0].positionId);

  // Airgap enforcement fails closed when hot_path_foundry_calls_forbidden !== true
  assert.throws(
    () => projectAccountLedgerProjection({ ...ledgerBody, hot_path_foundry_calls_forbidden: false, payload_digest: SHA_B }),
    /airgap violation/,
  );

  // 3. Engine native TimeSeries rolling window math (matching Market.spreadBpsAvg5)
  const points = [
    { t: '2026-12-16T00:00:00Z', v: 1.0 },
    { t: '2026-12-16T00:01:00Z', v: 2.0 },
    { t: '2026-12-16T00:02:00Z', v: 3.0 },
    { t: '2026-12-16T00:03:00Z', v: 4.0 },
    { t: '2026-12-16T00:04:00Z', v: 5.0 },
    { t: '2026-12-16T00:05:00Z', v: 6.0 },
  ];
  const avg5 = timeSeriesWindows(points, { size: 5, step: 1 }, 'avg');
  assert.deepEqual(avg5, [
    { t: '2026-12-16T00:04:00Z', v: 3.0 },
    { t: '2026-12-16T00:05:00Z', v: 4.0 },
  ]);
});
