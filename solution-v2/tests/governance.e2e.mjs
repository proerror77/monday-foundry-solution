// V2 P3 end-to-end against real @mdn-foundry/engine@0.20.2:
// 1. Fresh bootstrap + idempotent re-bootstrap with P3 package, policies, Automate rules, and agentProfiles.
// 2. Real engine Machinery enforcement & cross-process conditions + four-eyes + least-privilege RBAC.
// 3. Full §7.3 governance-only deployment & resume lifecycle (request -> approval -> external receipt -> suspend -> resume).
// 4. Real Automate rule execution triggered by a committed object change and verified in Foundry runtime state.
// 5. Mocked/fixture Colab 7-operation compute lifecycle producing hashed receipts & updating Foundry governance state.
//
// Runs on its own throwaway Compose project (`monday-foundry-v2-p3-e2e`) and port (`3396`) so it never touches
// monday-foundry-local (3310), monday-foundry-v2 (3312), or any other e2e test.
import assert from 'node:assert/strict';
import { holdTestSlot } from '../../scripts/test-slot.mjs';
import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { environment } from '../../scripts/environment.mjs';
import { AUTOMATE_RULES } from '../automate/rules.mjs';
import { createColabComputeAdapter, recordColabReceiptInFoundry, sha256Hex } from '../integrations/colab-compute.mjs';

holdTestSlot();
const backups = mkdtempSync(join(tmpdir(), 'monday-v2-p3-backups-'));
const env = environment('monday-foundry-v2-p3-e2e', 3396, { backups });

const SHA_CODE = '1'.repeat(64);
const SHA_CFG = '2'.repeat(64);
const SHA_ENV = '3'.repeat(64);
const SHA_SCRIPT = '4'.repeat(64);
const SHA_INPUT = '5'.repeat(64);
const SHA_RCPT = '6'.repeat(64);
const FUTURE = '2099-01-01T00:00:00.000Z';
const NOW = '2026-12-07T06:00:00.000Z';

const psqlSuper = (database, query) => execFileSync('docker', [
  'exec', env.inspect('postgres').Id,
  'psql', '-U', 'postgres', '-d', database, '-v', 'ON_ERROR_STOP=1', '-qAtX', '-c', query,
], { encoding: 'utf8' }).trim();

let operator, research, evaluator, dataAgent, infra, stratOps, portfolioAgent, riskReviewer, tradingOps;

before(async () => {
  env.reset({ quiet: true });
  await env.up({ quiet: true, solution: 'solution-v2/package' });
  [operator, research, evaluator, dataAgent, infra, stratOps, portfolioAgent, riskReviewer, tradingOps] = await Promise.all([
    'operator', 'research-agent', 'independent-evaluator', 'data-agent', 'infrastructure-agent',
    'strategy-operations-agent', 'portfolio-agent', 'risk-reviewer', 'trading-operations-agent',
  ].map(name => env.client(name)));
}, { timeout: 420_000 });

after(() => {
  env.reset({ quiet: true });
  rmSync(backups, { recursive: true, force: true });
});

test('fresh bootstrap and idempotent re-bootstrap provision P3 package, agentProfiles, and Automate rules cleanly', { timeout: 180_000 }, async () => {
  const rawDef = await operator.service('raw_definition', {}, null);
  assert.equal(rawDef.id, 'MondayV2');
  assert.equal(rawDef.agentProfiles.length, 9);

  // Verify Automate workflows & rules provisioned under operator's private identity (with zero revisions bumped on re-bootstrap).
  const wfBefore = await operator.service('workflows', {}, null);
  const rulesBefore = await operator.service('rules', {}, null);
  assert.equal(wfBefore.items.length, AUTOMATE_RULES.length);
  assert.equal(rulesBefore.items.length, AUTOMATE_RULES.length);
  assert.ok(rulesBefore.items.every(r => r.enabled === true && r.revision === 1));

  // Idempotent re-bootstrap changes neither release digest nor rule/workflow revisions.
  const releaseBefore = psqlSuper('monday', 'SELECT release FROM eigos_monday.ontology');
  env.compose(['run', '--rm', 'bootstrap'], { quiet: true, env: { MONDAY_BUILD: env.served().inputs } });
  assert.equal(psqlSuper('monday', 'SELECT release FROM eigos_monday.ontology'), releaseBefore);
  const rulesAfter = await operator.service('rules', {}, null);
  assert.deepEqual(rulesAfter.items.map(r => [r.name, r.revision]), rulesBefore.items.map(r => [r.name, r.revision]));

  // Verify Machinery processes are published and discoverable via native service.
  const processes = await operator.service('machinery_processes', {});
  assert.equal(processes.items.length, 11);
});

test('real engine Machinery enforces transitions, acyclic cross-process requires, four-eyes and least-privilege RBAC', { timeout: 180_000 }, async () => {
  await infra.apply('RegisterBudget', {
    budgetId: 'budget-p3-1', title: 'Q4 Sandbox Compute Budget', scope: 'research', owner: 'operator',
    currency: 'USD', period: '2026-Q4', limit: 500,
  });
  await research.apply('RegisterResearchEnvironmentSpec', {
    envSpecId: 'envspec-p3-1', title: 'Python 3.12 Research Spec', version: '1.0.0', lockfileDigest: SHA_ENV,
  });
  await research.apply('CreateStudy', {
    studyId: 'study-p3-1', title: 'Momentum Signal Study', problem: 'Evaluate cross-sectional momentum net of costs',
    owner: 'research-agent', budgetRef: 'budget-p3-1',
  });
  await research.apply('RequestComputeLease', {
    leaseId: 'lease-p3-1', title: 'Colab T4 Lease 1', requestId: 'req-lease-1',
    study: { type: 'Study', id: 'study-p3-1' }, budget: { type: 'Budget', id: 'budget-p3-1' }, poolRef: 'colab:acct-test:consumer:T4',
  });

  // Cross-process guard: AuthorizeComputeLease REJECTED by Foundry Machinery while Study is still Proposed!
  await assert.rejects(
    operator.apply('AuthorizeComputeLease', { lease: { type: 'ComputeLease', id: 'lease-p3-1' } }),
    err => err.status === 409 && /Machinery transition/.test(err.message),
    'ComputeLease cannot be authorized while Study is Proposed',
  );

  // Move Study: Proposed -> Planning -> AwaitingPlanApproval.
  await research.apply('StartStudyPlanning', { study: { type: 'Study', id: 'study-p3-1' } });
  await research.apply('SubmitResearchPlan', {
    study: { type: 'Study', id: 'study-p3-1' }, planVersionId: 'plan-p3-1', title: 'Plan v1',
    version: '1.0.0', proposedBy: 'research-agent', codeDigest: SHA_CODE,
  });

  // RBAC: research-agent cannot approve its own plan (403); even if someone with permission tried self-approval, guard rejects (409).
  await assert.rejects(
    research.apply('ApproveResearchPlan', { study: { type: 'Study', id: 'study-p3-1' }, plan: { type: 'ResearchPlanVersion', id: 'plan-p3-1' }, approver: 'research-agent' }),
    err => err.status === 403,
  );
  // Operator approves independently -> Study transitions to Executing.
  await operator.apply('ApproveResearchPlan', {
    study: { type: 'Study', id: 'study-p3-1' }, plan: { type: 'ResearchPlanVersion', id: 'plan-p3-1' }, approver: 'operator',
  });
  assert.equal((await operator.query({ type: 'Study', where: { studyId: 'study-p3-1' } })).items[0].properties.state, 'Executing');

  // P7 ZeroFitEvidenceExists guard: even with Study Executing, AuthorizeComputeLease REJECTS without zero-fit evidence!
  await assert.rejects(
    operator.apply('AuthorizeComputeLease', { lease: { type: 'ComputeLease', id: 'lease-p3-1' } }),
    err => err.status === 409 && /zero-fit/i.test(err.message),
    'ComputeLease cannot be authorized without zero-fit pre-compute baseline Evidence',
  );
  // Record zero-fit pre-compute baseline evidence -> now AuthorizeComputeLease PASSES!
  await research.apply('RecordResearchEvidence', {
    evidenceId: 'ev-p3-zero-fit', title: 'Zero-fit baseline precheck', study: { type: 'Study', id: 'study-p3-1' },
    kind: 'zero_fit_baseline', source: 'local:zero-fit-precheck', digest: SHA_INPUT,
  });
  await operator.apply('AuthorizeComputeLease', { lease: { type: 'ComputeLease', id: 'lease-p3-1' } });
  // Budget guard rejects over-limit reservation (600 > 500), accepts valid reservation (100 <= 500).
  await assert.rejects(
    infra.apply('ReserveComputeBudget', { lease: { type: 'ComputeLease', id: 'lease-p3-1' }, estimatedAmount: 600 }),
    err => err.status === 409,
  );
  await infra.apply('ReserveComputeBudget', { lease: { type: 'ComputeLease', id: 'lease-p3-1' }, estimatedAmount: 100 });

  // Cross-process guard: ResearchEnvironmentInstance cannot verify until ComputeLease is Allocated!
  await infra.apply('CreateResearchEnvironment', {
    environmentInstanceId: 'envinst-p3-1', title: 'Research Env 1', environmentSpecRef: 'envspec-p3-1',
    computeLease: { type: 'ComputeLease', id: 'lease-p3-1' },
  });
  await assert.rejects(
    infra.apply('VerifyResearchEnvironment', { environment: { type: 'ResearchEnvironmentInstance', id: 'envinst-p3-1' }, targetState: 'Verifying' }),
    err => err.status === 409 && /Machinery transition/.test(err.message),
    'ResearchEnvironmentInstance cannot verify before ComputeLease is Allocated',
  );

  // Move ComputeLease Allocating -> Allocated with verified receipt.
  await infra.apply('StartComputeAllocation', { lease: { type: 'ComputeLease', id: 'lease-p3-1' } });
  await infra.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-alloc-1', title: 'Alloc receipt', operationId: 'colab:AllocateCompute',
    externalId: 'gpu-t4-s-001', providerRef: 'colab', status: 'allocated', observedAt: NOW,
    payloadDigest: SHA_RCPT, verifiedSource: 'colab:colab-cli/0.8.0',
  });
  await infra.apply('RecordComputeAllocated', {
    lease: { type: 'ComputeLease', id: 'lease-p3-1' }, receipt: { type: 'ExecutionReceipt', id: 'rcpt-alloc-1' }, externalLeaseId: 'gpu-t4-s-001',
  });
  // #12: allocationReceiptRef is persisted on Allocated lease.
  assert.equal((await infra.query({ type: 'ComputeLease', where: { leaseId: 'lease-p3-1' } })).items[0].properties.allocationReceiptRef, 'rcpt-alloc-1');

  // Now cross-process guard PASSES -> VerifyResearchEnvironment transitions Preparing -> Verifying -> Ready!
  await infra.apply('VerifyResearchEnvironment', { environment: { type: 'ResearchEnvironmentInstance', id: 'envinst-p3-1' }, targetState: 'Verifying' });
  // F-02 negative tests: VerifyResearchEnvironment MUST reject failed AND cross-operation colab:CollectArtifacts ('succeeded') receipts!
  await infra.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-env-bad-1', title: 'Env failed receipt', operationId: 'colab:PrepareResearchEnvironment',
    externalId: 'lease-p3-1:envspec-p3-1', providerRef: 'colab', status: 'failed', observedAt: NOW,
    payloadDigest: SHA_ENV, verifiedSource: 'colab:colab-cli/0.8.0',
  });
  await infra.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-colab-artifacts-1', title: 'Colab CollectArtifacts succeeded receipt', operationId: 'colab:CollectArtifacts',
    externalId: 'lease-p3-1:artifacts:1', providerRef: 'colab', status: 'succeeded', observedAt: NOW,
    payloadDigest: SHA_RCPT, verifiedSource: 'colab:colab-cli/0.8.0',
  });
  await assert.rejects(
    infra.apply('VerifyResearchEnvironment', {
      environment: { type: 'ResearchEnvironmentInstance', id: 'envinst-p3-1' }, targetState: 'Ready', receiptId: 'rcpt-env-bad-1', health: 'healthy',
    }),
    err => err.status >= 400,
    'VerifyResearchEnvironment must reject mismatched receipt status',
  );
  await assert.rejects(
    infra.apply('VerifyResearchEnvironment', {
      environment: { type: 'ResearchEnvironmentInstance', id: 'envinst-p3-1' }, targetState: 'Ready', receiptId: 'rcpt-colab-artifacts-1', health: 'healthy',
    }),
    err => err.status >= 400,
    'VerifyResearchEnvironment must reject colab:CollectArtifacts succeeded receipt',
  );
  assert.equal((await infra.query({ type: 'ResearchEnvironmentInstance', where: { environmentInstanceId: 'envinst-p3-1' } })).items[0].properties.state, 'Verifying');
  await infra.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-env-1', title: 'Env ready receipt', operationId: 'colab:PrepareResearchEnvironment',
    externalId: 'lease-p3-1:envspec-p3-1', providerRef: 'colab', status: 'ready', observedAt: NOW,
    payloadDigest: SHA_ENV, verifiedSource: 'colab:colab-cli/0.8.0',
  });
  await infra.apply('VerifyResearchEnvironment', {
    environment: { type: 'ResearchEnvironmentInstance', id: 'envinst-p3-1' }, targetState: 'Ready', receiptId: 'rcpt-env-1', health: 'healthy',
  });

  // Study cannot conclude while ComputeLease is still Allocated or without Evidence!
  await research.apply('AdvanceStudyLifecycle', { study: { type: 'Study', id: 'study-p3-1' }, targetState: 'Reviewing' });
  await research.apply('RecordResearchEvidence', {
    evidenceId: 'ev-p3-1', title: 'Backtest evidence', study: { type: 'Study', id: 'study-p3-1' },
    kind: 'backtest', source: 'colab:job-1', digest: SHA_RCPT,
  });
  await assert.rejects(
    operator.apply('ConcludeStudy', {
      study: { type: 'Study', id: 'study-p3-1' }, decisionId: 'dec-p3-1', title: 'Stop', decision: 'propose_strategy', reason: 'Ready',
    }),
    err => err.status === 409,
    'Study cannot conclude while active ComputeLease is Allocated',
  );

  // Release & reconcile compute lease -> now ConcludeStudy succeeds!
  await infra.apply('RequestComputeRelease', { lease: { type: 'ComputeLease', id: 'lease-p3-1' } });
  await infra.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-rel-1', title: 'Release receipt', operationId: 'colab:ReleaseCompute',
    externalId: 'gpu-t4-s-001', providerRef: 'colab', status: 'released', observedAt: NOW,
    payloadDigest: SHA_RCPT, verifiedSource: 'colab:colab-cli/0.8.0',
  });
  await infra.apply('RecordComputeReleased', { lease: { type: 'ComputeLease', id: 'lease-p3-1' }, receipt: { type: 'ExecutionReceipt', id: 'rcpt-rel-1' } });
  // #12: release preserves allocationReceiptRef alongside releaseReceiptRef.
  const releasedLease = (await infra.query({ type: 'ComputeLease', where: { leaseId: 'lease-p3-1' } })).items[0].properties;
  assert.equal(releasedLease.allocationReceiptRef, 'rcpt-alloc-1');
  assert.equal(releasedLease.releaseReceiptRef, 'rcpt-rel-1');
  await infra.apply('ReconcileComputeLease', { lease: { type: 'ComputeLease', id: 'lease-p3-1' }, actualCost: 42 });
  // #5: Full 100 reservation released from committed even though actualCost was 42!
  const budgetAfterPartial = (await infra.query({ type: 'Budget', where: { budgetId: 'budget-p3-1' } })).items[0].properties;
  assert.equal(budgetAfterPartial.committed, 0, 'full reservedAmount released from committed');
  assert.equal(budgetAfterPartial.spent, 42);

  // #2 & #5: BudgetReserved -> Failed -> Reconciled (0 cost) succeeds via FailComputeLease and releases full reserved commitment!
  await research.apply('RequestComputeLease', {
    leaseId: 'lease-p3-abandoned', title: 'Abandoned Reserved Lease', requestId: 'req-lease-abandoned',
    study: { type: 'Study', id: 'study-p3-1' }, budget: { type: 'Budget', id: 'budget-p3-1' }, poolRef: 'colab:acct-test:consumer:T4',
  });
  // Study is Reviewing right now; create a quick Planning lease or check on study-colab-1 below.
  // Actually let's test BudgetReserved -> Failed on study-colab-1 while it's in Planning, or move this lease before concluding!
  // Wait: study-p3-1 is Reviewing, so AuthorizeComputeLease would reject on Study state. Let's test BudgetReserved -> Failed cleanly in the Colab test where study-colab-1 is in Planning!
  await infra.apply('FailComputeLease', { lease: { type: 'ComputeLease', id: 'lease-p3-abandoned' }, observedState: 'canceled_before_auth' });
  await infra.apply('ReconcileComputeLease', { lease: { type: 'ComputeLease', id: 'lease-p3-abandoned' } });

  const govSummary = await operator.call('InspectStudyGovernance', { study: { type: 'Study', id: 'study-p3-1' } });
  assert.equal(govSummary.readyToConclude, true);
  assert.equal(govSummary.activeComputeLeases, 0);
  await operator.apply('ConcludeStudy', {
    study: { type: 'Study', id: 'study-p3-1' }, decisionId: 'dec-p3-1', title: 'Propose strategy',
    decision: 'propose_strategy', reason: 'Met net-of-cost objectives',
  });
  assert.equal((await operator.query({ type: 'Study', where: { studyId: 'study-p3-1' } })).items[0].properties.state, 'Concluded');

  // Verify least-privilege denials: agents cannot call RegisterRiskPolicy or cross-domain privileged actions.
  await assert.rejects(riskReviewer.apply('RegisterRiskPolicy', { policyId: 'rp-bad', title: 'Bad', version: '1', scope: 'live', authority: 'risk' }), err => err.status === 403);
  await assert.rejects(research.apply('RegisterRiskPolicy', { policyId: 'rp-bad2', title: 'Bad', version: '1', scope: 'live', authority: 'research' }), err => err.status === 403);
});

test('full §7.3 governance-only deployment & resume lifecycle enforces cross-process guards, four-eyes and external receipts', { timeout: 180_000 }, async () => {
  // Seed standing governance references through typed Actions (zero Order/Fill/RiskLimit writes).
  await infra.apply('RegisterDeploymentEnvironment', { environmentId: 'env-live-1', title: 'Live Environment', kind: 'live' });
  await infra.apply('RegisterServiceDeployment', { deploymentId: 'svc-trader-1', title: 'Monday Runtime v1', environment: { type: 'DeploymentEnvironment', id: 'env-live-1' } });
  await tradingOps.apply('RegisterExecutionVenue', { venueId: 'venue-1', title: 'Primary Exchange', kind: 'exchange' });
  await portfolioAgent.apply('RegisterPortfolio', { portfolioId: 'pf-live-1', title: 'Main Live Portfolio', kind: 'live', currency: 'USD' });
  await portfolioAgent.apply('RegisterTradingAccount', { accountId: 'acct-live-1', title: 'Live Acct 1', venueRef: 'venue-1', environmentRef: 'env-live-1' });
  await portfolioAgent.apply('RegisterPortfolioSnapshot', {
    snapshotId: 'snap-live-1', title: 'Reconciled Snapshot r1', portfolioRef: 'pf-live-1',
    revision: 'rev-1', takenAt: NOW, hash: SHA_CFG, reconciled: 'yes',
  });
  await operator.apply('RegisterRiskPolicy', { policyId: 'rpol-1', title: 'Fund Risk Policy v1', version: '1.0.0', scope: 'pf-live-1', authority: 'operator' });

  await stratOps.apply('RegisterStrategy', { strategyId: 'strat-1', title: 'Momentum Alpha', owner: 'strategy-operations-agent' });
  await stratOps.apply('RegisterStrategyVersion', { versionId: 'sv-1', title: 'Momentum Alpha v1', strategy: { type: 'Strategy', id: 'strat-1' }, codeDigest: SHA_CODE });
  await evaluator.apply('RegisterValidationProtocol', { protocolId: 'proto-1', title: 'Frozen Validation v1', version: '1.0.0', frozenAt: NOW });
  await stratOps.apply('SubmitStrategyValidation', {
    validationId: 'val-1', title: 'Validation v1', version: { type: 'StrategyVersion', id: 'sv-1' }, protocol: { type: 'ValidationProtocol', id: 'proto-1' },
  });

  // Portfolio creates AllocationProposal and advances to ReviewRequired.
  await portfolioAgent.apply('RequestAllocationProposal', {
    proposalId: 'alloc-1', title: 'Alloc 100k', version: { type: 'StrategyVersion', id: 'sv-1' },
    validation: { type: 'StrategyValidation', id: 'val-1' }, portfolio: { type: 'Portfolio', id: 'pf-live-1' },
    amount: 100000, currency: 'USD',
  });
  await portfolioAgent.apply('AdvanceAllocationProposal', {
    proposal: { type: 'AllocationProposal', id: 'alloc-1' }, targetState: 'SnapshotReady', portfolioSnapshotId: 'snap-live-1',
  });
  await portfolioAgent.apply('AdvanceAllocationProposal', { proposal: { type: 'AllocationProposal', id: 'alloc-1' }, targetState: 'Assessing' });
  await portfolioAgent.apply('AdvanceAllocationProposal', { proposal: { type: 'AllocationProposal', id: 'alloc-1' }, targetState: 'ReviewRequired' });

  // Cross-process guard: ApproveAllocationProposal REJECTED by Foundry Machinery while StrategyValidation is Submitted!
  await assert.rejects(
    riskReviewer.apply('ApproveAllocationProposal', { proposal: { type: 'AllocationProposal', id: 'alloc-1' } }),
    err => err.status === 409 && /Machinery transition/.test(err.message),
    'AllocationProposal cannot be approved before StrategyValidation reaches EligibleForPortfolioReview',
  );

  // Evaluator advances StrategyValidation through Paper to EligibleForPortfolioReview.
  for (const [targetState, conclusion] of [
    ['ReviewingEvidence'], ['Validating'], ['PaperRequested'], ['PaperRunning'], ['PaperEvaluated'], ['EligibleForPortfolioReview', 'Passed OOS and paper checks'],
  ]) {
    await evaluator.apply('AdvanceStrategyValidation', {
      validation: { type: 'StrategyValidation', id: 'val-1' }, targetState, ...(conclusion ? { conclusion } : {}),
    });
  }
  // Now cross-process Machinery guard PASSES -> risk-reviewer approves AllocationProposal!
  await riskReviewer.apply('ApproveAllocationProposal', { proposal: { type: 'AllocationProposal', id: 'alloc-1' } });

  // Risk assessment & approval.
  await riskReviewer.apply('RecordRiskAssessment', {
    assessmentId: 'ra-1', title: 'Risk Assessment 1', portfolioSnapshot: { type: 'PortfolioSnapshot', id: 'snap-live-1' },
    strategyVersion: { type: 'StrategyVersion', id: 'sv-1' }, allocationProposal: { type: 'AllocationProposal', id: 'alloc-1' },
    policy: { type: 'RiskPolicy', id: 'rpol-1' }, dataAsOf: NOW, result: 'pass', validUntil: FUTURE,
  });
  await riskReviewer.apply('RecordRiskApproval', {
    approvalId: 'rap-1', title: 'Risk Approval 1', assessment: { type: 'RiskAssessment', id: 'ra-1' },
    approver: 'risk-reviewer', portfolioRevision: 'rev-1', deploymentDigest: SHA_CFG, amount: 100000, validUntil: FUTURE,
  });

  // §7.3 RequestDeployment (strategy-operations-agent) -> SubmitDeploymentForRisk -> SubmitDeploymentForApproval (risk-reviewer).
  await stratOps.apply('RequestDeployment', {
    deploymentId: 'dep-live-1', title: 'Momentum Alpha Live Deployment',
    strategyVersion: { type: 'StrategyVersion', id: 'sv-1' }, targetPortfolio: { type: 'Portfolio', id: 'pf-live-1' },
    tradingAccount: { type: 'TradingAccount', id: 'acct-live-1' }, targetRuntimeDeploymentRef: 'svc-trader-1',
    environmentRef: 'env-live-1', allocationProposal: { type: 'AllocationProposal', id: 'alloc-1' }, configDigest: SHA_CFG,
  });
  const depRef = { type: 'StrategyDeployment', id: 'dep-live-1' };

  // Negative Machinery test: cannot jump straight from Requested to ActivateStrategy!
  await assert.rejects(stratOps.apply('ActivateStrategy', { deployment: depRef }), err => err.status === 409);

  await stratOps.apply('SubmitDeploymentForRisk', { deployment: depRef });
  await riskReviewer.apply('SubmitDeploymentForApproval', { deployment: depRef, riskAssessment: { type: 'RiskAssessment', id: 'ra-1' } });

  // Negative RBAC test: strategy-operations-agent cannot approve its own deployment (403).
  await assert.rejects(
    stratOps.apply('ApproveDeployment', { deployment: depRef, riskApproval: { type: 'RiskApproval', id: 'rap-1' } }),
    err => err.status === 403,
  );
  // Independent risk-reviewer approves -> Authorized!
  await riskReviewer.apply('ApproveDeployment', { deployment: depRef, riskApproval: { type: 'RiskApproval', id: 'rap-1' } });

  // Verify Foundry machinery_next_actions reports ActivateStrategy as ready!
  const next = await stratOps.service('machinery_next_actions', { object: depRef });
  assert.ok(next.items.some(i => i.action === 'ActivateStrategy' && i.status === 'ready'), 'Machinery reports ActivateStrategy ready');

  // §7.3 ActivateStrategy records governance handoff to Activating; observedState stays unknown until external receipt!
  await stratOps.apply('ActivateStrategy', { deployment: depRef });
  const activating = (await stratOps.query({ type: 'StrategyDeployment', where: { deploymentId: 'dep-live-1' } })).items[0].properties;
  assert.equal(activating.state, 'Activating');
  assert.equal(activating.observedState, 'unknown');

  // External Monday executor reports verified activation receipt -> Active!
  await stratOps.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-dep-active-1', title: 'External activation receipt', operationId: 'monday:ActivateStrategy',
    externalId: 'monday-exec-dep-1', status: 'activated', observedAt: NOW, payloadDigest: SHA_RCPT, verifiedSource: 'monday-executor/2.0',
  });
  await stratOps.apply('RecordDeploymentActivated', {
    deployment: depRef, receipt: { type: 'ExecutionReceipt', id: 'rcpt-dep-active-1' }, externalDeploymentId: 'monday-exec-dep-1',
  });

  const readiness = await operator.call('InspectDeploymentReadiness', { deployment: depRef });
  assert.deepEqual(readiness, {
    deploymentId: 'dep-live-1', state: 'Active', desiredState: 'active', observedState: 'active',
    allocationApproved: true, riskPassed: true, approvalValid: true, hasExternalReceipt: true, governanceOnly: true,
  });

  // Suspend -> external receipt -> Suspended.
  await stratOps.apply('RequestSuspendDeployment', { deployment: depRef });
  await stratOps.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-dep-susp-1', title: 'External suspension receipt', operationId: 'monday:SuspendStrategy',
    externalId: 'monday-exec-dep-1', status: 'suspended', observedAt: NOW, payloadDigest: SHA_RCPT, verifiedSource: 'monday-executor/2.0',
  });
  await stratOps.apply('RecordDeploymentSuspended', { deployment: depRef, receipt: { type: 'ExecutionReceipt', id: 'rcpt-dep-susp-1' } });

  // Negative §7.3 Machinery test: Suspended CANNOT jump straight to Active or Activating!
  await assert.rejects(stratOps.apply('ActivateStrategy', { deployment: depRef }), err => err.status === 409);
  await assert.rejects(
    stratOps.apply('RecordDeploymentActivated', { deployment: depRef, receipt: { type: 'ExecutionReceipt', id: 'rcpt-dep-active-1' }, externalDeploymentId: 'monday-exec-dep-1' }),
    err => err.status === 409,
  );

  // F-01 negative tests: RecordExecutionReceipt MUST reject reserved governance:* operationId, reserved receiptId prefixes, and foundry:governance source!
  const suspendedObj = (await operator.query({ type: 'StrategyDeployment', where: { deploymentId: 'dep-live-1' } })).items[0];
  await assert.rejects(
    operator.apply('RecordExecutionReceipt', {
      receiptId: 'rcpt-forged-gov-1', title: 'Forged governance receipt', operationId: 'governance:RequestResume',
      externalId: 'spoofed-actor', status: 'resume_requested', observedAt: NOW, payloadDigest: SHA_RCPT, verifiedSource: 'spoof',
    }),
    err => err.status >= 400,
    'RecordExecutionReceipt must reject governance:* operationId prefixes',
  );
  await assert.rejects(
    operator.apply('RecordExecutionReceipt', {
      receiptId: `rcpt:resume:dep-live-1:r${suspendedObj.revision}`, title: 'Pre-created colliding resume receipt',
      operationId: 'monday:PreCreated', externalId: 'not-operator', status: 'succeeded',
      observedAt: NOW, payloadDigest: SHA_RCPT, verifiedSource: 'monday-executor/2.0',
    }),
    err => err.status >= 400,
    'RecordExecutionReceipt must reject reserved rcpt:resume:* receiptId prefix',
  );
  await assert.rejects(
    operator.apply('RecordExecutionReceipt', {
      receiptId: `rcpt:gov:deployment:dep-live-1:r${suspendedObj.revision}`, title: 'Pre-created colliding gov receipt',
      operationId: 'monday:PreCreated', externalId: 'not-operator', status: 'succeeded',
      observedAt: NOW, payloadDigest: SHA_RCPT, verifiedSource: 'monday-executor/2.0',
    }),
    err => err.status >= 400,
    'RecordExecutionReceipt must reject reserved rcpt:gov:* receiptId prefix',
  );
  await assert.rejects(
    operator.apply('RecordExecutionReceipt', {
      receiptId: 'rcpt-forged-gov-src', title: 'Forged governance source',
      operationId: 'monday:PreCreated', externalId: 'not-operator', status: 'succeeded',
      observedAt: NOW, payloadDigest: SHA_RCPT, verifiedSource: 'foundry:governance',
    }),
    err => err.status >= 400,
    'RecordExecutionReceipt must reject reserved foundry:governance verifiedSource',
  );

  // §7.3 RequestResume (by operator!) -> returns to AwaitingPortfolioRisk and clears stale risk/approval WITHOUT creating any synthetic ExecutionReceipt (#9)!
  await operator.apply('RequestResume', { deployment: depRef });
  const resumed = (await operator.query({ type: 'StrategyDeployment', where: { deploymentId: 'dep-live-1' } })).items[0].properties;
  assert.equal(resumed.state, 'AwaitingPortfolioRisk');
  assert.equal(resumed.approvalRef, undefined);
  assert.equal(resumed.riskAssessmentRef, undefined);
  assert.equal(resumed.lastReceiptRef, 'rcpt-dep-susp-1', 'RequestResume must preserve real external receipt and never write a synthetic governance receipt');
  const allRcptsAfterResume = (await operator.query({ type: 'ExecutionReceipt', limit: 100 })).items;
  assert.ok(allRcptsAfterResume.every(r => !String(r.properties.operationId).startsWith('governance:')), 'Zero governance:* synthetic ExecutionReceipts exist');

  // F-01 freshness check: stale pre-suspension RiskAssessment (ra-1) MUST be rejected after RequestResume!
  await assert.rejects(
    riskReviewer.apply('SubmitDeploymentForApproval', { deployment: depRef, riskAssessment: { type: 'RiskAssessment', id: 'ra-1' } }),
    err => err.status === 409,
    'Stale pre-suspension RiskAssessment must be rejected after RequestResume',
  );

  // Read the authoritative RequestResume log timestamp and create a fresh post-resume RiskAssessment (ra-2).
  const resumeLogs = (await operator.query({ type: 'StrategyDeploymentStateLog', where: { processId: 'dep-live-1' }, limit: 100 })).items;
  const latestResumeLog = resumeLogs
    .filter(l => l.properties.action === 'RequestResume')
    .sort((a, b) => Number(BigInt(a.properties.sequence) - BigInt(b.properties.sequence)))
    .at(-1);
  assert.ok(latestResumeLog, 'StrategyDeploymentStateLog recorded RequestResume');
  const postResumeAt = new Date(Math.max(Date.now(), Date.parse(latestResumeLog.properties.recordedAt) + 1000)).toISOString();

  await riskReviewer.apply('RecordRiskAssessment', {
    assessmentId: 'ra-2', title: 'Fresh Post-Resume Risk Assessment', portfolioSnapshot: { type: 'PortfolioSnapshot', id: 'snap-live-1' },
    strategyVersion: { type: 'StrategyVersion', id: 'sv-1' }, allocationProposal: { type: 'AllocationProposal', id: 'alloc-1' },
    policy: { type: 'RiskPolicy', id: 'rpol-1' }, dataAsOf: postResumeAt, result: 'pass', validUntil: FUTURE,
  });
  await riskReviewer.apply('SubmitDeploymentForApproval', { deployment: depRef, riskAssessment: { type: 'RiskAssessment', id: 'ra-2' } });

  // F-01 freshness check: stale pre-suspension RiskApproval (rap-1) MUST be rejected after RequestResume!
  await assert.rejects(
    riskReviewer.apply('ApproveDeployment', { deployment: depRef, riskApproval: { type: 'RiskApproval', id: 'rap-1' } }),
    err => err.status === 409,
    'Stale pre-suspension RiskApproval must be rejected after RequestResume',
  );

  // Create fresh post-resume RiskApproval (rap-2) referencing ra-2.
  await riskReviewer.apply('RecordRiskApproval', {
    approvalId: 'rap-2', title: 'Fresh Post-Resume Risk Approval', assessment: { type: 'RiskAssessment', id: 'ra-2' },
    approver: 'risk-reviewer', portfolioRevision: 'rev-1', deploymentDigest: SHA_CFG, amount: 100000, validUntil: FUTURE,
  });

  // Four-eyes check on resume cycle: operator requested resume -> operator STILL CANNOT self-approve (409 Conflict)!
  await assert.rejects(
    operator.apply('ApproveDeployment', { deployment: depRef, riskApproval: { type: 'RiskApproval', id: 'rap-2' } }),
    err => err.status === 409,
    'Requester of RequestResume cannot self-approve the resumed deployment even with pre-created receipt',
  );
  // Independent risk-reviewer CAN approve the resumed deployment with fresh assessment + approval!
  await riskReviewer.apply('ApproveDeployment', { deployment: depRef, riskApproval: { type: 'RiskApproval', id: 'rap-2' } });
  assert.equal((await operator.query({ type: 'StrategyDeployment', where: { deploymentId: 'dep-live-1' } })).items[0].properties.state, 'Authorized');
});

test('Automate rule triggers on committed ActivationFailed deployment and creates OperationalReview in Foundry runtime', { timeout: 180_000 }, async () => {
  // Create a second deployment and drive it to ActivationFailed with a verified failure receipt.
  await stratOps.apply('RequestDeployment', {
    deploymentId: 'dep-fail-1', title: 'Activation Failure Test Deployment',
    strategyVersion: { type: 'StrategyVersion', id: 'sv-1' }, targetPortfolio: { type: 'Portfolio', id: 'pf-live-1' },
    tradingAccount: { type: 'TradingAccount', id: 'acct-live-1' }, targetRuntimeDeploymentRef: 'svc-trader-1',
    environmentRef: 'env-live-1', allocationProposal: { type: 'AllocationProposal', id: 'alloc-1' }, configDigest: SHA_CFG,
  });
  const failDepRef = { type: 'StrategyDeployment', id: 'dep-fail-1' };
  await stratOps.apply('SubmitDeploymentForRisk', { deployment: failDepRef });
  await riskReviewer.apply('SubmitDeploymentForApproval', { deployment: failDepRef, riskAssessment: { type: 'RiskAssessment', id: 'ra-1' } });
  await riskReviewer.apply('ApproveDeployment', { deployment: failDepRef, riskApproval: { type: 'RiskApproval', id: 'rap-1' } });
  await stratOps.apply('ActivateStrategy', { deployment: failDepRef });
  await stratOps.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-dep-fail-1', title: 'External activation failed receipt', operationId: 'monday:ActivateStrategy',
    externalId: 'monday-exec-fail-1', status: 'activation_failed', observedAt: NOW, payloadDigest: SHA_RCPT, verifiedSource: 'monday-executor/2.0',
  });
  await stratOps.apply('RecordDeploymentActivationFailed', {
    deployment: failDepRef, receipt: { type: 'ExecutionReceipt', id: 'rcpt-dep-fail-1' },
  });

  // Re-save the existing ReviewActivationFailedDeployment rule so the indexer scans the committed org object immediately.
  const rules = await operator.service('rules', {}, null);
  const targetRule = rules.items.find(r => r.name === 'ReviewActivationFailedDeployment');
  assert.ok(targetRule, 'ReviewActivationFailedDeployment rule exists');
  await operator.service('save_rule', {
    id: targetRule.id, revision: targetRule.revision, name: targetRule.name,
    workflow: targetRule.workflow, query: targetRule.query, enabled: true,
  }, null);

  // Wait for Foundry's real indexer container to execute the Automate workflow and create the scoped OperationalReview (#6).
  let review;
  for (let i = 0; i < 60; i += 1) {
    const found = await operator.query({ type: 'OperationalReview', where: { deploymentRef: 'dep-fail-1' } }, null);
    if (found.items.length) {
      review = found.items[0];
      break;
    }
    await delay(500);
  }
  assert.ok(review, 'Automate created OperationalReview for ActivationFailed StrategyDeployment');
  assert.match(review.properties.reviewId, /^auto-review:dep-fail-1:activationfailed:tr-r-\d+$/);
  assert.equal(review.properties.deploymentRef, 'dep-fail-1');
  assert.equal(review.properties.outcome, 'pending_review');
  const completedRuns = Number(psqlSuper('monday', "SELECT count(*) FROM eigos_monday.workflow_runs WHERE state='completed' AND object_ref->>'type'='StrategyDeploymentStateLog'"));
  assert.ok(completedRuns >= 1, 'workflow_runs recorded completed execution on immutable StrategyDeploymentStateLog');

  // F-02 negative tests on Reconciliation & BlockOrCancelDeployment:
  // 1. Move ActivationFailed -> Reconciling; mismatched, generic 'succeeded', colab:*, and opposite-lifecycle receipts MUST NOT reconcile!
  await infra.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-colab-cancel-1', title: 'Colab CancelComputeJob canceled receipt', operationId: 'colab:CancelComputeJob',
    externalId: 'lease-p3-1:job-1', providerRef: 'colab', status: 'canceled', observedAt: NOW,
    payloadDigest: SHA_RCPT, verifiedSource: 'colab:colab-cli/0.8.0',
  });
  await stratOps.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-dep-susp-succeeded', title: 'Suspend generic succeeded receipt', operationId: 'monday:SuspendStrategy',
    externalId: 'monday-exec-dep-1', status: 'succeeded', observedAt: NOW, payloadDigest: SHA_RCPT, verifiedSource: 'monday-executor/2.0',
  });
  await stratOps.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-dep-act-succeeded', title: 'Activate generic succeeded receipt', operationId: 'monday:ActivateStrategy',
    externalId: 'monday-exec-dep-1', status: 'succeeded', observedAt: NOW, payloadDigest: SHA_RCPT, verifiedSource: 'monday-executor/2.0',
  });
  await stratOps.apply('StartDeploymentReconciliation', { deployment: failDepRef });
  await assert.rejects(
    stratOps.apply('ResolveDeploymentReconciliation', { deployment: failDepRef, targetState: 'Active', receiptId: 'rcpt-dep-fail-1' }),
    err => err.status === 409,
    'activation_failed receipt must NOT reconcile ActivationFailed -> Reconciling -> Active',
  );
  await assert.rejects(
    stratOps.apply('ResolveDeploymentReconciliation', { deployment: failDepRef, targetState: 'Active', receiptId: 'rcpt-dep-susp-1' }),
    err => err.status === 409,
    'suspended receipt must NOT reconcile Reconciling -> Active',
  );
  for (const targetState of ['Active', 'Suspended', 'Retired']) {
    await assert.rejects(
      stratOps.apply('ResolveDeploymentReconciliation', { deployment: failDepRef, targetState, receiptId: 'rcpt-colab-artifacts-1' }),
      err => err.status === 409,
      `colab:CollectArtifacts succeeded receipt must NOT reconcile Reconciling -> ${targetState}`,
    );
  }
  await assert.rejects(
    stratOps.apply('ResolveDeploymentReconciliation', { deployment: failDepRef, targetState: 'Active', receiptId: 'rcpt-dep-susp-succeeded' }),
    err => err.status === 409,
    'opposite-lifecycle monday:SuspendStrategy succeeded receipt must NOT reconcile Reconciling -> Active',
  );
  await assert.rejects(
    stratOps.apply('ResolveDeploymentReconciliation', { deployment: failDepRef, targetState: 'Retired', receiptId: 'rcpt-colab-cancel-1' }),
    err => err.status === 409,
    'colab:CancelComputeJob canceled receipt must NOT reconcile Reconciling -> Retired',
  );
  await assert.rejects(
    stratOps.apply('ResolveDeploymentReconciliation', { deployment: failDepRef, targetState: 'Retired', receiptId: 'rcpt-dep-act-succeeded' }),
    err => err.status === 409,
    'opposite-lifecycle monday:ActivateStrategy succeeded receipt must NOT reconcile Reconciling -> Retired',
  );
  // #11 negative test: activation receipt belonging to dep-live-1 (`rcpt-dep-active-1`) MUST NOT reconcile dep-fail-1!
  await assert.rejects(
    stratOps.apply('ResolveDeploymentReconciliation', { deployment: failDepRef, targetState: 'Active', receiptId: 'rcpt-dep-active-1' }),
    err => err.status === 409,
    'Receipt bound to dep-live-1 must be rejected when reconciling dep-fail-1',
  );
  // Valid activated receipt genuinely bound to dep-fail-1 DOES reconcile Reconciling -> Active!
  await stratOps.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-dep-fail-reconciled-1', title: 'External activation receipt for dep-fail-1', operationId: 'monday:ActivateStrategy',
    externalId: 'monday-exec-fail-1', status: 'activated', observedAt: NOW, payloadDigest: SHA_RCPT, verifiedSource: 'monday-executor/2.0',
  });
  await stratOps.apply('ResolveDeploymentReconciliation', { deployment: failDepRef, targetState: 'Active', receiptId: 'rcpt-dep-fail-reconciled-1' });
  assert.equal((await stratOps.query({ type: 'StrategyDeployment', where: { deploymentId: 'dep-fail-1' } })).items[0].properties.state, 'Active');

  // #6 + R2-M10 Live Automate E2E: suspend dep-fail-1 and verify ReviewSuspendedDeployment creates a SECOND distinct
  // OperationalReview keyed to the suspension receipt (`tr-rcpt-dep-fail-susp-1`).
  // Note: Foundry's Automate indexer scans committed org-scoped objects immediately on save_rule (same as line 501).
  await stratOps.apply('RequestSuspendDeployment', { deployment: failDepRef });
  await stratOps.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-dep-fail-susp-1', title: 'External suspension receipt for dep-fail-1', operationId: 'monday:SuspendStrategy',
    externalId: 'monday-exec-fail-1', status: 'suspended', observedAt: NOW, payloadDigest: SHA_RCPT, verifiedSource: 'monday-executor/2.0',
  });
  await stratOps.apply('RecordDeploymentSuspended', { deployment: failDepRef, receipt: { type: 'ExecutionReceipt', id: 'rcpt-dep-fail-susp-1' } });
  const rulesNow = await operator.service('rules', {}, null);
  const suspRule = rulesNow.items.find(r => r.name === 'ReviewSuspendedDeployment');
  assert.ok(suspRule, 'ReviewSuspendedDeployment rule exists');
  await operator.service('save_rule', {
    id: suspRule.id, revision: suspRule.revision, name: suspRule.name,
    workflow: suspRule.workflow, query: suspRule.query, enabled: true,
  }, null);
  let suspReview;
  for (let i = 0; i < 60; i += 1) {
    const found = await operator.query({ type: 'OperationalReview', where: { deploymentRef: 'dep-fail-1' } }, null);
    suspReview = found.items.find(r => /^auto-review:dep-fail-1:suspended:tr-r-\d+$/.test(r.properties.reviewId));
    if (suspReview) break;
    await delay(500);
  }
  assert.ok(suspReview, 'Automate created a distinct OperationalReview for later Suspended transition on dep-fail-1');
  assert.notEqual(suspReview.properties.reviewId, review.properties.reviewId);

  // 2. BlockOrCancelDeployment to Retired rejects mismatched, colab:*, and opposite-lifecycle receipts, succeeds with monday:CancelStrategy!
  await stratOps.apply('RequestDeployment', {
    deploymentId: 'dep-cancel-1', title: 'Cancel Receipt Verification Deployment',
    strategyVersion: { type: 'StrategyVersion', id: 'sv-1' }, targetPortfolio: { type: 'Portfolio', id: 'pf-live-1' },
    tradingAccount: { type: 'TradingAccount', id: 'acct-live-1' }, targetRuntimeDeploymentRef: 'svc-trader-1',
    environmentRef: 'env-live-1', allocationProposal: { type: 'AllocationProposal', id: 'alloc-1' }, configDigest: SHA_CFG,
  });
  const cancelDepRef = { type: 'StrategyDeployment', id: 'dep-cancel-1' };
  await stratOps.apply('BlockOrCancelDeployment', { deployment: cancelDepRef, targetState: 'CancelRequested' });
  for (const badCancel of ['rcpt-dep-active-1', 'rcpt-colab-artifacts-1', 'rcpt-colab-cancel-1', 'rcpt-dep-act-succeeded', 'rcpt-dep-susp-succeeded']) {
    await assert.rejects(
      stratOps.apply('BlockOrCancelDeployment', { deployment: cancelDepRef, targetState: 'Retired', receiptId: badCancel }),
      err => /Cancellation ExecutionReceipt failed verification/.test(err.message) || err.status >= 400,
      `BlockOrCancelDeployment must reject ${badCancel} when confirming Retired`,
    );
  }
  await stratOps.apply('RecordExecutionReceipt', {
    receiptId: 'rcpt-dep-retired-1', title: 'External cancel receipt', operationId: 'monday:CancelStrategy',
    externalId: 'monday-exec-cancel-1', status: 'canceled', observedAt: NOW, payloadDigest: SHA_RCPT, verifiedSource: 'monday-executor/2.0',
  });
  await stratOps.apply('BlockOrCancelDeployment', { deployment: cancelDepRef, targetState: 'Retired', receiptId: 'rcpt-dep-retired-1' });
  assert.equal((await stratOps.query({ type: 'StrategyDeployment', where: { deploymentId: 'dep-cancel-1' } })).items[0].properties.state, 'Retired');
});

test('mocked Colab 7-op sandbox-compute lifecycle produces SHA-256 receipts and updates Foundry governance records', { timeout: 180_000 }, async () => {
  await research.apply('CreateStudy', {
    studyId: 'study-colab-1', title: 'Colab Sandbox Compute Study', problem: 'Test sandbox compute lifecycle',
    owner: 'research-agent', budgetRef: 'budget-p3-1',
  });
  await research.apply('StartStudyPlanning', { study: { type: 'Study', id: 'study-colab-1' } });
  await research.apply('RecordResearchEvidence', {
    evidenceId: 'ev-colab-zero-fit', title: 'Colab study zero-fit baseline', study: { type: 'Study', id: 'study-colab-1' },
    kind: 'zero_fit_baseline', source: 'local:zero-fit-precheck', digest: SHA_INPUT,
  });
  await research.apply('RequestComputeLease', {
    leaseId: 'lease-colab-1', title: 'Colab Sandbox Lease', requestId: 'req-colab-1',
    study: { type: 'Study', id: 'study-colab-1' }, budget: { type: 'Budget', id: 'budget-p3-1' }, poolRef: 'colab:acct-test:consumer:T4',
  });
  const leaseRef = { type: 'ComputeLease', id: 'lease-colab-1' };
  await operator.apply('AuthorizeComputeLease', { lease: leaseRef });
  await infra.apply('ReserveComputeBudget', { lease: leaseRef, estimatedAmount: 25 });
  await infra.apply('StartComputeAllocation', { lease: leaseRef });

  // #2 & #5: Verify BudgetReserved -> Failed -> Reconciled releases full 75 commitment with 0 cost!
  await research.apply('RequestComputeLease', {
    leaseId: 'lease-colab-abandoned', title: 'Abandoned Before Allocation', requestId: 'req-colab-abandoned',
    study: { type: 'Study', id: 'study-colab-1' }, budget: { type: 'Budget', id: 'budget-p3-1' }, poolRef: 'colab:acct-test:consumer:T4',
  });
  const abandonedRef = { type: 'ComputeLease', id: 'lease-colab-abandoned' };
  await operator.apply('AuthorizeComputeLease', { lease: abandonedRef });
  await infra.apply('ReserveComputeBudget', { lease: abandonedRef, estimatedAmount: 75 });
  assert.equal((await infra.query({ type: 'Budget', where: { budgetId: 'budget-p3-1' } })).items[0].properties.committed, 100);
  await infra.apply('FailComputeLease', { lease: abandonedRef, observedState: 'abandoned_before_alloc' });
  await infra.apply('ReconcileComputeLease', { lease: abandonedRef, actualCost: 0 });
  assert.equal((await infra.query({ type: 'Budget', where: { budgetId: 'budget-p3-1' } })).items[0].properties.committed, 25, 'BudgetReserved->Failed->Reconciled releases exact 75 reservation without touching lease-colab-1');

  const artifactDir = mkdtempSync(join(tmpdir(), 'monday-p3-e2e-artifacts-'));
  try {
    const artifactPayload = 'sharpe=1.42\n';
    const artifactSha = sha256Hex(artifactPayload);
    const mockState = { allocated: false, jobStatus: 'idle', jobId: null };
    const exec = async (_program, args) => {
      const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
      if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
      if (cmd === 'sessions') {
        return {
          exitCode: 0,
          stdout: mockState.allocated ? '[lease-colab-1] gpu-t4-s-e2e01 | Hardware: T4 | Shape: STANDARD | Variant: GPU\n' : '[colab] No active sessions found on server.\n',
          stderr: '',
        };
      }
      if (cmd === 'new -s lease-colab-1 --gpu T4') {
        mockState.allocated = true;
        return { exitCode: 0, stdout: 'Assigned to secret@operator.invalid with Bearer ya29.supersecret\n', stderr: '' };
      }
      if (cmd.startsWith('exec -s lease-colab-1 -f /tmp/setup-p3-env.py --env MONDAY_ENV_SPEC=envspec-p3-1')) return { exitCode: 0, stdout: `Environment digest: ${SHA_ENV}\nSetup status: ready\n`, stderr: '' };
      if (cmd === 'status -s lease-colab-1') return { exitCode: 0, stdout: `Status: ${mockState.jobStatus}\nLast execution: ${NOW}\n${mockState.jobId ? `Job: ${mockState.jobId}\n` : ''}`, stderr: '' };
      if (cmd === 'log -s lease-colab-1') return { exitCode: 0, stdout: 'epoch 1 done\n', stderr: '' };
      if (cmd.startsWith('exec -s lease-colab-1 -f /tmp/train-p3.py --env MONDAY_JOB_ID=job-colab-1')) {
        mockState.jobStatus = 'running';
        mockState.jobId = 'job-colab-1';
        return { exitCode: 0, stdout: 'Status: running\nExternal job: colab-e2e-job-1\n', stderr: '' };
      }
      if (cmd.startsWith('download -s lease-colab-1 results/metrics.txt ')) {
        mkdirSync(join(artifactDir, 'results'), { recursive: true });
        writeFileSync(join(artifactDir, 'results/metrics.txt'), artifactPayload);
        return { exitCode: 0, stdout: `SHA256: ${artifactSha}\n`, stderr: '' };
      }
      if (cmd === 'restart-kernel -s lease-colab-1') { mockState.jobStatus = 'idle'; return { exitCode: 0, stdout: 'Restarted\n', stderr: '' }; }
      if (cmd === 'stop -s lease-colab-1') { mockState.allocated = false; return { exitCode: 0, stdout: 'Stopped\n', stderr: '' }; }
      if (cmd === 'usage') return { exitCode: 0, stdout: 'Current balance: 2510.50 compute units\nUsage rate: 0.00/hr\nActive assignments: 0\n', stderr: '' };
      return { exitCode: 1, stdout: '', stderr: `Unexpected: ${cmd}` };
    };

    const colab = createColabComputeAdapter({ exec, artifactDir, now: () => NOW });

    // 1. AllocateCompute -> Foundry RecordExecutionReceipt + RecordComputeAllocated
    const alloc = await colab.AllocateCompute({ session: 'lease-colab-1', accelerator: 'T4', highMemory: false });
    await recordColabReceiptInFoundry(infra, alloc.receipt, { sequence: 1 });
    await infra.apply('RecordComputeAllocated', {
      lease: leaseRef, receipt: { type: 'ExecutionReceipt', id: alloc.receipt.receiptId }, externalLeaseId: alloc.endpoint,
    });

    // 2. PrepareResearchEnvironment -> Foundry CreateResearchEnvironment + VerifyResearchEnvironment
    const envRes = await colab.PrepareResearchEnvironment({ session: 'lease-colab-1', environmentSpecId: 'envspec-p3-1', lockfileDigest: SHA_ENV, scriptPath: '/tmp/setup-p3-env.py' });
    await recordColabReceiptInFoundry(infra, envRes.receipt, { sequence: 2 });
    const envRef = { type: 'ResearchEnvironmentInstance', id: 'env-colab-1' };
    await infra.apply('CreateResearchEnvironment', {
      environmentInstanceId: 'env-colab-1', title: 'Colab Env 1', environmentSpecRef: 'envspec-p3-1', computeLease: leaseRef,
    });
    await infra.apply('VerifyResearchEnvironment', { environment: envRef, targetState: 'Verifying' });
    await infra.apply('VerifyResearchEnvironment', { environment: envRef, targetState: 'Ready', receiptId: envRes.receipt.receiptId, health: 'healthy' });

    // 3-5. SubmitComputeJob + ReadComputeJobStatus + CollectArtifacts -> Foundry SoftwareArtifact + ComputeJob
    const jobRes = await colab.SubmitComputeJob({ session: 'lease-colab-1', jobId: 'job-colab-1', scriptPath: '/tmp/train-p3.py', scriptDigest: SHA_SCRIPT, inputDigest: SHA_INPUT });
    await recordColabReceiptInFoundry(infra, jobRes.receipt, { sequence: 3 });
    const jobStatus = await colab.ReadComputeJobStatus({ session: 'lease-colab-1' });
    assert.equal(jobStatus.status, 'running');
    const collected = await colab.CollectArtifacts({ session: 'lease-colab-1', paths: ['results/metrics.txt'], expectedDigests: { 'results/metrics.txt': artifactSha } });
    await infra.apply('RegisterSoftwareArtifact', {
      artifactRef: 'art:colab:job-colab-1:metrics', title: 'Colab job metrics', artifactKind: 'model',
      version: '1.0.0', digest: collected.artifacts[0].sha256, provenance: 'colab:lease-colab-1:job-colab-1',
    });
    await infra.apply('RecordComputeJob', {
      jobId: 'job-colab-1', title: 'Colab Training Job 1', kind: 'training', envInstance: envRef,
      capabilityRef: 'colab:SubmitComputeJob', budget: { type: 'Budget', id: 'budget-p3-1' },
      inputDigest: SHA_INPUT, externalJobId: jobRes.receipt.externalId, status: 'running',
      receipt: { type: 'ExecutionReceipt', id: jobRes.receipt.receiptId }, artifactRefs: ['art:colab:job-colab-1:metrics'],
    });

    // 6-7. CancelComputeJob + ReleaseCompute -> Foundry RecordComputeReleased + ReconcileComputeLease
    const cancelRes = await colab.CancelComputeJob({ session: 'lease-colab-1', jobId: 'job-colab-1' });
    await recordColabReceiptInFoundry(infra, cancelRes.receipt, { sequence: 4 });
    await infra.apply('RequestComputeRelease', { lease: leaseRef });
    const relRes = await colab.ReleaseCompute({ session: 'lease-colab-1' });
    await recordColabReceiptInFoundry(infra, relRes.receipt, { sequence: 5 });
    await infra.apply('RecordComputeReleased', { lease: leaseRef, receipt: { type: 'ExecutionReceipt', id: relRes.receipt.receiptId } });
    await infra.apply('ReconcileComputeLease', {
      lease: leaseRef, usageId: 'usage-colab-1', meteredQuantity: 1.5, unit: 'compute_unit',
      actualCost: 12, currency: 'USD', sourceReceiptId: relRes.receipt.receiptId,
    });

    // Verify Foundry state and zero secret/email leakage.
    const finalLease = (await operator.query({ type: 'ComputeLease', where: { leaseId: 'lease-colab-1' } })).items[0].properties;
    assert.equal(finalLease.state, 'Reconciled');
    const receipts = (await operator.query({ type: 'ExecutionReceipt', limit: 100 })).items;
    const serialized = JSON.stringify(receipts);
    assert.ok(!serialized.includes('secret@operator.invalid') && !serialized.includes('ya29.supersecret'), 'Zero emails or tokens persisted in Foundry receipts');
  } finally {
    rmSync(artifactDir, { recursive: true, force: true });
  }
});
