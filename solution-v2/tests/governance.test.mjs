// V2 P3 unit tests: §6.5/§7.3/§8.2 governance-only Actions & Functions, Machinery executable transitions &
// cross-process guards, §11 Automate rules, §12 agentProfiles, and the 7-operation Colab sandbox-compute adapter.
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { compileMachineryExecution } from '@mdn-foundry/engine/packages/ontology/process-definition.js';
import { saveRuleSchema, workflowSchema } from '@mdn-foundry/engine/packages/runtime/automation.js';
import { AUTOMATE_RULES } from '../automate/rules.mjs';
import { guards, queries, register } from '../implementation.mjs';
import { allowListed } from '../integrations/cli.mjs';
import {
  COLAB_COMPUTE_COMMANDS, COLAB_COMPUTE_OPERATIONS, createColabComputeAdapter,
  redactOutput, sha256Hex, validateColabInput,
} from '../integrations/colab-compute.mjs';
import { colabRows } from '../integrations/colab.mjs';
import { fixtureExec } from '../integrations/discover.mjs';
import { MACHINERY } from '../machinery/index.mjs';
import { document } from '../ontology/index.mjs';
import { CATALOGUE } from '../resources/catalogue.mjs';
import { DOMAIN_SOURCES } from '../resources/domains.mjs';

const model = new Ontology(document);
const roles = JSON.parse(readFileSync(new URL('../policies/roles.json', import.meta.url), 'utf8'));

const SHA_A = 'a'.repeat(64);
const SHA_B = 'b'.repeat(64);
const SHA_C = 'c'.repeat(64);
const FUTURE = '2099-01-01T00:00:00.000Z';
const PAST = '2020-01-01T00:00:00.000Z';

function mockObjects(records = {}, links = {}) {
  return {
    async read(ref, asOf) {
      const hit = records[`${ref.type}:${ref.id}`];
      if (!hit) throw Object.assign(new Error(`Not found: ${ref.type}:${ref.id}`), { name: 'NotFound', status: 404 });
      if (asOf?.knowledgeAt && hit.createdAt && Date.parse(hit.createdAt) > Date.parse(asOf.knowledgeAt)) {
        throw Object.assign(new Error('Object is unavailable at the requested asOf point'), { name: 'NotFound', status: 404 });
      }
      return { ref, revision: hit.revision ?? 1, properties: hit.properties ?? hit };
    },
    async follow(ref, nav) {
      const key = `${ref.type}:${ref.id}:${nav}`;
      return (links[key] ?? []).map(item => (item.ref ? item : { ref: { type: item.type, id: item.id }, properties: item.properties }));
    },
    async query({ type, where = {} }) {
      if (type.endsWith('StateLog') && where.processId) {
        const baseType = type.slice(0, -'StateLog'.length);
        const key = `${baseType}:${where.processId}:stateLogs`;
        return { items: (links[key] ?? []).map(item => (item.ref ? item : { ref: { type: item.type, id: item.id }, properties: item.properties })) };
      }
      return { items: [] };
    },
  };
}

test('P3 Ontology has 1:1 handler parity, zero external effects, and zero direct order/risk-limit mutations', () => {
  const { handlers, sources } = register();
  const declaredFns = document.functionTypes.map(f => f.apiName);
  assert.deepEqual([...handlers.keys()].sort(), [...declaredFns].sort());
  assert.equal(sources.size, Object.keys(CATALOGUE).length + Object.keys(DOMAIN_SOURCES).length);

  // Zero Action may declare external webhook/dispatch effects or touch Order/Fill/Position/Balance/RiskLimit.
  const forbiddenTargets = new Set(['Order', 'Fill', 'Position', 'Balance', 'RiskLimit']);
  for (const action of document.actionTypes) {
    assert.equal(action.effects, undefined, `${action.apiName} must not declare external dispatch effects`);
    for (const targetType of Object.values(action.objectParameters)) {
      assert.ok(!forbiddenTargets.has(targetType), `${action.apiName} must never mutate ${targetType}`);
    }
    assert.doesNotMatch(action.apiName, /PlaceOrder|CancelOrder|SetRiskLimit|ModifyRiskLimit|ExecuteTrade|SignTransaction/i, action.apiName);
  }
  // Every edit function uses pure Foundry graph edits; zero raw network/process imports in implementation.mjs.
  const implBytes = readFileSync(new URL('../implementation.mjs', import.meta.url), 'utf8');
  assert.ok(!/^\s*import\s+/m.test(implBytes), 'implementation.mjs imports nothing');
  assert.ok(!/\bfetch\s*\(|\bchild_process\b|\bexecFile\b/.test(implBytes), 'implementation.mjs performs zero external I/O');
});

test('Machinery compiles all 11 processes with executable transitions and acyclic cross-process requires guards', () => {
  const compiled = compileMachineryExecution(model);
  assert.equal(compiled.byType.size, MACHINERY.length);
  for (const { type } of MACHINERY) {
    const edges = compiled.byType.get(type) ?? [];
    assert.ok(edges.length > 0, `${type} has executable Machinery transitions`);
  }

  // Verify specific cross-process conditions from the architecture (§10).
  const hasRequire = (type, action, reqProcess, reqLink, reqState) => (compiled.byType.get(type) ?? []).some(e =>
    e.action === action && (e.execution.requires ?? []).some(r =>
      r.process === reqProcess && r.link === reqLink && r.states.includes(reqState)));

  assert.ok(hasRequire('DataPreparationRequest', 'SubmitDataPreparation', 'StudyStateLog', 'study', 'Executing'));
  assert.ok(hasRequire('ComputeLease', 'AuthorizeComputeLease', 'StudyStateLog', 'study', 'Planning'));
  assert.ok(hasRequire('ResearchEnvironmentInstance', 'VerifyResearchEnvironment', 'ComputeLeaseStateLog', 'computeLease', 'Allocated'));
  assert.ok(hasRequire('AllocationProposal', 'ApproveAllocationProposal', 'StrategyValidationStateLog', 'validation', 'EligibleForPortfolioReview'));
  assert.ok(hasRequire('StrategyDeployment', 'SubmitDeploymentForApproval', 'AllocationProposalStateLog', 'allocationProposal', 'Approved'));
  assert.ok(hasRequire('StrategyDeployment', 'ApproveDeployment', 'AllocationProposalStateLog', 'allocationProposal', 'Approved'));
  assert.ok(hasRequire('StrategyDeployment', 'ActivateStrategy', 'AllocationProposalStateLog', 'allocationProposal', 'Approved'));

  // Structural §7.3 invariant: Suspended -> Active is impossible; RequestResume returns to AwaitingPortfolioRisk.
  const depEdges = compiled.byType.get('StrategyDeployment');
  assert.ok(depEdges.some(e => e.action === 'RequestResume' && e.from === 'Suspended' && e.to === 'AwaitingPortfolioRisk'));
  assert.ok(!depEdges.some(e => e.from === 'Suspended' && e.to === 'Active'));
  assert.ok(!depEdges.some(e => e.from === 'Authorized' && e.to === 'Active'));
});

test('§12 agentProfiles align 1:1 with roles.json least-privilege grants and expose zero forbidden actions', () => {
  const profileToPrincipal = {
    ResearchAgent: 'research-agent',
    IndependentEvaluator: 'independent-evaluator',
    DataAgent: 'data-agent',
    InfrastructureAgent: 'infrastructure-agent',
    StrategyOperationsAgent: 'strategy-operations-agent',
    PortfolioAgent: 'portfolio-agent',
    RiskReviewer: 'risk-reviewer',
    SecurityAgent: 'security-agent',
    TradingOperationsAgent: 'trading-operations-agent',
  };
  assert.deepEqual(document.agentProfiles.map(p => p.apiName).sort(), Object.keys(profileToPrincipal).sort());
  for (const profile of document.agentProfiles) {
    const principalName = profileToPrincipal[profile.apiName];
    const role = roles.principals[principalName];
    assert.ok(role, principalName);
    assert.deepEqual([...profile.actions].sort(), [...role.actions].sort(), `${profile.apiName} actions match roles.json`);
    assert.ok(profile.terms.length >= 3, `${profile.apiName} has discovery terms`);
    assert.ok((profile.instructions ?? []).length >= 1, `${profile.apiName} has guard instructions`);
  }
});

test('§11 Automate rules validate against Foundry schemas and are strictly governance/alerting/reconciliation only', () => {
  assert.ok(AUTOMATE_RULES.length >= 4);
  const forbiddenActions = new Set([
    'ActivateStrategy', 'ApproveDeployment', 'ApproveAllocationProposal', 'ApproveResearchPlan',
    'RecordRiskApproval', 'RequestResume', 'RegisterRiskPolicy', 'RequestDeployment',
  ]);
  const dummyWorkflowId = '00000000-0000-4000-8000-000000000001';
  for (const spec of AUTOMATE_RULES) {
    const wf = workflowSchema.parse({ ...spec.workflow, revision: 0 });
    assert.ok(wf.steps.length >= 1);
    for (const step of wf.steps) {
      assert.ok(model.actions.has(step.action), `${spec.name} references unknown action ${step.action}`);
      assert.ok(!forbiddenActions.has(step.action), `Automate rule ${spec.name} must never invoke ${step.action}`);
    }
    const rule = saveRuleSchema.parse({ ...spec.rule, workflow: dummyWorkflowId, revision: 0 });
    assert.ok(model.objects.has(rule.query.type), `${spec.name} queries valid object type`);
  }
});

test('§6.5 Research, Data, and Compute guards enforce four-eyes, markings, evidence, budget and verified receipts', async () => {
  // 1. PlanApproverIsIndependent: rejects self-approval by string or by StudyStateLog actor, accepts distinct approver.
  const studyRef = { type: 'Study', id: 'study-1' };
  const planRef = { type: 'ResearchPlanVersion', id: 'plan-1' };
  const objects = mockObjects(
    { 'ResearchPlanVersion:plan-1': { studyRef: 'study-1', approvalState: 'proposed', proposedBy: 'research-agent' } },
    { 'Study:study-1:stateLogs': [{ type: 'StudyStateLog', id: '1', properties: { sequence: '1', action: 'SubmitResearchPlan', newState: 'AwaitingPlanApproval', actor: 'actor-research' } }] },
  );
  assert.equal(await guards.PlanApproverIsIndependent({ study: studyRef, plan: planRef, approver: 'research-agent' }, { objects, principal: { owner: 'org:monday', actorOwner: 'actor-op' } }), false);
  assert.equal(await guards.PlanApproverIsIndependent({ study: studyRef, plan: planRef, approver: 'operator' }, { objects, principal: { owner: 'org:monday', actorOwner: 'actor-research' } }), false);
  assert.equal(await guards.PlanApproverIsIndependent({ study: studyRef, plan: planRef, approver: 'operator' }, { objects, principal: { owner: 'org:monday', actorOwner: 'actor-op' } }), true);

  // 2. StudyReadyToConclude: rejects missing evidence or active compute leases; accepts once evidence exists and leases settled.
  assert.equal(await guards.StudyReadyToConclude({ study: studyRef }, { objects: mockObjects({}, { 'Study:study-1:evidence': [], 'Study:study-1:computeLeases': [] }) }), false);
  assert.equal(await guards.StudyReadyToConclude({ study: studyRef }, {
    objects: mockObjects({}, {
      'Study:study-1:evidence': [{ type: 'Evidence', id: 'ev-1', properties: {} }],
      'Study:study-1:computeLeases': [{ type: 'ComputeLease', id: 'l-1', properties: { state: 'Allocated' } }],
    }),
  }), false);
  assert.equal(await guards.StudyReadyToConclude({ study: studyRef }, {
    objects: mockObjects({}, {
      'Study:study-1:evidence': [{ type: 'Evidence', id: 'ev-1', properties: {} }],
      'Study:study-1:computeLeases': [{ type: 'ComputeLease', id: 'l-1', properties: { state: 'Reconciled' } }],
    }),
  }), true);

  // 3. EvaluationKeepsReportMarkings: rejects dropping SEALED_HOLDOUT.
  const reportObj = mockObjects({ 'BacktestReport:rep-1': { markings: ['FOLD_VALIDATION', 'SEALED_HOLDOUT'] } });
  assert.equal(await guards.EvaluationKeepsReportMarkings({ report: { type: 'BacktestReport', id: 'rep-1' }, markings: ['FOLD_VALIDATION'] }, { objects: reportObj }), false);
  assert.equal(await guards.EvaluationKeepsReportMarkings({ report: { type: 'BacktestReport', id: 'rep-1' }, markings: ['FOLD_VALIDATION', 'SEALED_HOLDOUT'] }, { objects: reportObj }), true);

  // 4. DataPrepResolutionIsValid (#7): Accepted requires passing DataQualityReport covering the requested Dataset.
  const dqObjs = mockObjects({
    'DataPreparationRequest:dp-1': { datasetRef: 'ds-a' },
    'DatasetVersion:dv-a': { datasetRef: 'ds-a' },
    'DatasetVersion:dv-b': { datasetRef: 'ds-b' },
    'DataQualityReport:dq-pass': { result: 'pass', datasetVersionRef: 'dv-a' },
    'DataQualityReport:dq-wrong-ds': { result: 'pass', datasetVersionRef: 'dv-b' },
    'DataQualityReport:dq-fail': { result: 'fail', datasetVersionRef: 'dv-a' },
  });
  assert.equal(await guards.DataPrepResolutionIsValid({ request: { type: 'DataPreparationRequest', id: 'dp-1' }, targetState: 'Accepted' }, { objects: dqObjs }), false);
  assert.equal(await guards.DataPrepResolutionIsValid({ request: { type: 'DataPreparationRequest', id: 'dp-1' }, targetState: 'Accepted', qualityReportId: 'dq-fail' }, { objects: dqObjs }), false);
  assert.equal(await guards.DataPrepResolutionIsValid({ request: { type: 'DataPreparationRequest', id: 'dp-1' }, targetState: 'Accepted', qualityReportId: 'dq-wrong-ds' }, { objects: dqObjs }), false);
  assert.equal(await guards.DataPrepResolutionIsValid({ request: { type: 'DataPreparationRequest', id: 'dp-1' }, targetState: 'Accepted', qualityReportId: 'dq-pass' }, { objects: dqObjs }), true);
  assert.equal(await guards.DataPrepResolutionIsValid({ request: { type: 'DataPreparationRequest', id: 'dp-1' }, targetState: 'Rejected' }, { objects: dqObjs }), true);

  // 5. BudgetCoversComputeLease: rejects over-limit reservations.
  const budgetObjs = mockObjects({}, { 'ComputeLease:l-1:budget': [{ type: 'Budget', id: 'b-1', properties: { limit: 100, committed: 60, spent: 25 } }] });
  assert.equal(await guards.BudgetCoversComputeLease({ lease: { type: 'ComputeLease', id: 'l-1' }, estimatedAmount: 20 }, { objects: budgetObjs }), false);
  assert.equal(await guards.BudgetCoversComputeLease({ lease: { type: 'ComputeLease', id: 'l-1' }, estimatedAmount: 15 }, { objects: budgetObjs }), true);
  assert.equal(await guards.BudgetCoversComputeLease({ lease: { type: 'ComputeLease', id: 'l-1' }, estimatedAmount: -1 }, { objects: budgetObjs }), false);

  // 6. ExecutionReceiptIsVerified: rejects bad digest, missing source/externalId, wrong status, wrong operation, or forbidden prefix.
  const rcptObjs = mockObjects({
    'ExecutionReceipt:ok': { payloadDigest: SHA_A, operationId: 'monday:ActivateStrategy', externalId: 'ext-1', verifiedSource: 'monday-executor/1.0', status: 'activated' },
    'ExecutionReceipt:colab-artifacts': { payloadDigest: SHA_A, operationId: 'colab:CollectArtifacts', externalId: 'lease-1:artifacts:1', providerRef: 'colab', verifiedSource: 'colab:colab-cli/0.8.0', status: 'succeeded' },
    'ExecutionReceipt:bad-sha': { payloadDigest: 'not-a-sha', operationId: 'monday:ActivateStrategy', externalId: 'ext-1', verifiedSource: 'monday-executor/1.0', status: 'activated' },
    'ExecutionReceipt:no-src': { payloadDigest: SHA_A, operationId: 'monday:ActivateStrategy', externalId: 'ext-1', verifiedSource: '', status: 'activated' },
  });
  assert.equal(await guards.ExecutionReceiptIsVerified({ receipt: { type: 'ExecutionReceipt', id: 'ok' }, expectedStatuses: ['activated'], expectedOperations: ['ActivateStrategy'], forbiddenPrefixes: ['colab', 'gcp', 'governance'] }, { objects: rcptObjs }), true);
  assert.equal(await guards.ExecutionReceiptIsVerified({ receipt: { type: 'ExecutionReceipt', id: 'ok' }, expectedStatuses: ['retired'] }, { objects: rcptObjs }), false);
  assert.equal(await guards.ExecutionReceiptIsVerified({ receipt: { type: 'ExecutionReceipt', id: 'ok' }, expectedStatuses: ['activated'], expectedOperations: ['SuspendStrategy'] }, { objects: rcptObjs }), false);
  assert.equal(await guards.ExecutionReceiptIsVerified({ receipt: { type: 'ExecutionReceipt', id: 'colab-artifacts' }, expectedStatuses: ['activated', 'active'], expectedOperations: ['ActivateStrategy'], forbiddenPrefixes: ['colab', 'gcp', 'governance'] }, { objects: rcptObjs }), false);
  assert.equal(await guards.ExecutionReceiptIsVerified({ receipt: { type: 'ExecutionReceipt', id: 'colab-artifacts' }, expectedStatuses: ['allocated', 'assigned'], expectedOperations: ['AllocateCompute'] }, { objects: rcptObjs }), false);
  assert.equal(await guards.ExecutionReceiptIsVerified({ receipt: { type: 'ExecutionReceipt', id: 'bad-sha' } }, { objects: rcptObjs }), false);
  assert.equal(await guards.ExecutionReceiptIsVerified({ receipt: { type: 'ExecutionReceipt', id: 'no-src' } }, { objects: rcptObjs }), false);
});

test('§7.3 StrategyDeployment & Risk guards enforce four-eyes, digest match, freshness, receipt proof and read-only inspection', async () => {
  const depRef = { type: 'StrategyDeployment', id: 'dep-1' };
  const raRef = { type: 'RiskAssessment', id: 'ra-1' };
  const apRef = { type: 'RiskApproval', id: 'ap-1' };
  const BEFORE_RESUME = '2026-12-07T01:00:00.000Z';
  const RESUME_AT = '2026-12-07T02:00:00.000Z';
  const AFTER_RESUME = '2026-12-07T03:00:00.000Z';

  const baseRecords = {
    'StrategyVersion:sv-1': { codeDigest: SHA_A },
    'AllocationProposal:alloc-1': { versionRef: 'sv-1', portfolioRef: 'pf-1', portfolioSnapshotRef: 'snap-ok', amount: 100, state: 'Approved' },
    'PortfolioSnapshot:snap-ok': { portfolioRef: 'pf-1', revision: 'rev-1', reconciled: 'yes' },
    'PortfolioSnapshot:snap-no': { portfolioRef: 'pf-1', revision: 'rev-1', reconciled: 'no' },
    'PortfolioSnapshot:snap-other': { portfolioRef: 'pf-other', revision: 'rev-1', reconciled: 'yes' },
    'RiskAssessment:ra-1': { createdAt: AFTER_RESUME, properties: { result: 'pass', dataAsOf: AFTER_RESUME, validUntil: FUTURE, portfolioSnapshotRef: 'snap-ok', strategyVersionRef: 'sv-1', allocationProposalRef: 'alloc-1' } },
    'RiskAssessment:ra-wrong-snap': { createdAt: AFTER_RESUME, properties: { result: 'pass', dataAsOf: AFTER_RESUME, validUntil: FUTURE, portfolioSnapshotRef: 'snap-other', strategyVersionRef: 'sv-1', allocationProposalRef: 'alloc-1' } },
    'RiskAssessment:ra-pre-resume': { createdAt: BEFORE_RESUME, properties: { result: 'pass', dataAsOf: AFTER_RESUME, validUntil: FUTURE, portfolioSnapshotRef: 'snap-ok', strategyVersionRef: 'sv-1', allocationProposalRef: 'alloc-1' } },
    'RiskAssessment:ra-stale-data': { createdAt: AFTER_RESUME, properties: { result: 'pass', dataAsOf: BEFORE_RESUME, validUntil: FUTURE, portfolioSnapshotRef: 'snap-ok', strategyVersionRef: 'sv-1', allocationProposalRef: 'alloc-1' } },
    'RiskAssessment:ra-expired': { createdAt: AFTER_RESUME, properties: { result: 'pass', dataAsOf: AFTER_RESUME, validUntil: PAST, portfolioSnapshotRef: 'snap-ok', strategyVersionRef: 'sv-1', allocationProposalRef: 'alloc-1' } },
    'RiskAssessment:ra-fail': { createdAt: AFTER_RESUME, properties: { result: 'fail', dataAsOf: AFTER_RESUME, validUntil: FUTURE, portfolioSnapshotRef: 'snap-ok', strategyVersionRef: 'sv-1', allocationProposalRef: 'alloc-1' } },
    'RiskApproval:ap-1': { createdAt: AFTER_RESUME, properties: { assessmentRef: 'ra-1', approver: 'risk-reviewer', portfolioRevision: 'rev-1', deploymentDigest: SHA_B, amount: 100, validUntil: FUTURE } },
    'RiskApproval:ap-stale-rev': { createdAt: AFTER_RESUME, properties: { assessmentRef: 'ra-1', approver: 'risk-reviewer', portfolioRevision: 'rev-0', deploymentDigest: SHA_B, amount: 100, validUntil: FUTURE } },
    'RiskApproval:ap-underfunded': { createdAt: AFTER_RESUME, properties: { assessmentRef: 'ra-1', approver: 'risk-reviewer', portfolioRevision: 'rev-1', deploymentDigest: SHA_B, amount: 1, validUntil: FUTURE } },
    'RiskApproval:ap-pre-resume': { createdAt: BEFORE_RESUME, properties: { assessmentRef: 'ra-1', approver: 'risk-reviewer', portfolioRevision: 'rev-1', deploymentDigest: SHA_B, amount: 100, validUntil: FUTURE } },
    'RiskApproval:ap-wrong-digest': { createdAt: AFTER_RESUME, properties: { assessmentRef: 'ra-1', approver: 'risk-reviewer', portfolioRevision: 'rev-1', deploymentDigest: SHA_C, amount: 100, validUntil: FUTURE } },
    'RiskApproval:ap-expired': { createdAt: AFTER_RESUME, properties: { assessmentRef: 'ra-1', approver: 'risk-reviewer', portfolioRevision: 'rev-1', deploymentDigest: SHA_B, amount: 100, validUntil: PAST } },
    'StrategyDeployment:dep-1': {
      deploymentId: 'dep-1', state: 'AwaitingApproval', desiredState: 'active', observedState: 'unknown',
      strategyVersionRef: 'sv-1', allocationProposalRef: 'alloc-1', riskAssessmentRef: 'ra-1', approvalRef: 'ap-1',
      configDigest: SHA_B, externalDeploymentId: 'exec-dep-1', lastReceiptRef: 'rcpt-spoofed-resume',
    },
    'ExecutionReceipt:rcpt-spoofed-resume': {
      payloadDigest: SHA_A, operationId: 'governance:RequestResume', externalId: 'actor-someone-else', verifiedSource: 'spoof', status: 'resume_requested',
    },
    'ExecutionReceipt:rcpt-1': { payloadDigest: SHA_A, operationId: 'monday:ActivateStrategy', externalId: 'exec-dep-1', verifiedSource: 'monday-exec', status: 'activated' },
    'ExecutionReceipt:rcpt-other-dep': { payloadDigest: SHA_A, operationId: 'monday:ActivateStrategy', externalId: 'exec-dep-other', verifiedSource: 'monday-exec', status: 'activated' },
    'ExecutionReceipt:rcpt-fail': { payloadDigest: SHA_A, operationId: 'monday:ActivateStrategy', externalId: 'exec-dep-1', verifiedSource: 'monday-exec', status: 'activation_failed' },
    'ExecutionReceipt:rcpt-susp': { payloadDigest: SHA_A, operationId: 'monday:SuspendStrategy', externalId: 'exec-dep-1', verifiedSource: 'monday-exec', status: 'suspended' },
    'ExecutionReceipt:rcpt-ret': { payloadDigest: SHA_A, operationId: 'monday:RetireStrategy', externalId: 'exec-dep-1', verifiedSource: 'monday-exec', status: 'retired' },
    'ExecutionReceipt:rcpt-colab-artifacts': { payloadDigest: SHA_A, operationId: 'colab:CollectArtifacts', externalId: 'lease-1:artifacts:1', providerRef: 'colab', verifiedSource: 'colab:colab-cli/0.8.0', status: 'succeeded' },
    'ExecutionReceipt:rcpt-colab-cancel': { payloadDigest: SHA_A, operationId: 'colab:CancelComputeJob', externalId: 'lease-1:job-1', providerRef: 'colab', verifiedSource: 'colab:colab-cli/0.8.0', status: 'canceled' },
    'ExecutionReceipt:rcpt-susp-succeeded': { payloadDigest: SHA_A, operationId: 'monday:SuspendStrategy', externalId: 'exec-dep-1', verifiedSource: 'monday-exec', status: 'succeeded' },
    'ExecutionReceipt:rcpt-act-succeeded': { payloadDigest: SHA_A, operationId: 'monday:ActivateStrategy', externalId: 'exec-dep-1', verifiedSource: 'monday-exec', status: 'succeeded' },
    'ExecutionReceipt:rcpt-susp-activated': { payloadDigest: SHA_A, operationId: 'monday:SuspendStrategy', externalId: 'exec-dep-1', verifiedSource: 'monday-exec', status: 'activated' },
    'ExecutionReceipt:rcpt-env-ready': { payloadDigest: SHA_A, operationId: 'colab:PrepareResearchEnvironment', externalId: 'lease-1:env-1', providerRef: 'colab', verifiedSource: 'colab:colab-cli/0.8.0', status: 'ready' },
    'ExecutionReceipt:rcpt-env-succeeded': { payloadDigest: SHA_A, operationId: 'colab:PrepareResearchEnvironment', externalId: 'lease-1:env-1', providerRef: 'colab', verifiedSource: 'colab:colab-cli/0.8.0', status: 'succeeded' },
    'ExecutionReceipt:rcpt-monday-ready': { payloadDigest: SHA_A, operationId: 'monday:ActivateStrategy', externalId: 'exec-dep-1', verifiedSource: 'monday-exec', status: 'ready' },
  };
  const baseLinks = {
    'StrategyDeployment:dep-1:stateLogs': [
      { type: 'StrategyDeploymentStateLog', id: '1', properties: { sequence: '1', action: 'RequestDeployment', newState: 'Requested', actor: 'actor-stratops', recordedAt: BEFORE_RESUME } },
      { type: 'StrategyDeploymentStateLog', id: '2', properties: { sequence: '2', action: 'RequestResume', newState: 'AwaitingPortfolioRisk', actor: 'actor-op', recordedAt: RESUME_AT } },
    ],
    'RiskAssessment:ra-1:allocationProposal': [{ type: 'AllocationProposal', id: 'alloc-1', properties: {} }],
    'AllocationProposal:alloc-1:stateLogs': [
      { type: 'AllocationProposalStateLog', id: '1', properties: { sequence: '1', action: 'RequestAllocationProposal', newState: 'Requested', actor: 'actor-portfolio' } },
    ],
  };
  const objects = mockObjects(baseRecords, baseLinks);

  // Snapshot reconciliation check.
  assert.equal(await guards.AllocationSnapshotIsReconciled({ proposal: { type: 'AllocationProposal', id: 'alloc-1' }, targetState: 'SnapshotReady', portfolioSnapshotId: 'snap-no' }, { objects }), false);
  assert.equal(await guards.AllocationSnapshotIsReconciled({ proposal: { type: 'AllocationProposal', id: 'alloc-1' }, targetState: 'SnapshotReady', portfolioSnapshotId: 'snap-ok' }, { objects }), true);

  // Allocation & RiskApproval four-eyes checks.
  assert.equal(await guards.AllocationApproverIsIndependent({ proposal: { type: 'AllocationProposal', id: 'alloc-1' } }, { objects, principal: { actorOwner: 'actor-portfolio' } }), false);
  assert.equal(await guards.AllocationApproverIsIndependent({ proposal: { type: 'AllocationProposal', id: 'alloc-1' } }, { objects, principal: { actorOwner: 'actor-risk' } }), true);
  assert.equal(await guards.RiskApprovalIsIndependent({ assessment: raRef, approver: 'portfolio-agent', deploymentDigest: SHA_B, validUntil: FUTURE }, { objects, principal: { actorOwner: 'actor-portfolio' } }), false);
  assert.equal(await guards.RiskApprovalIsIndependent({ assessment: { type: 'RiskAssessment', id: 'ra-fail' }, approver: 'risk-reviewer', deploymentDigest: SHA_B, validUntil: FUTURE }, { objects, principal: { actorOwner: 'actor-risk' } }), false);
  assert.equal(await guards.RiskApprovalIsIndependent({ assessment: raRef, approver: 'risk-reviewer', deploymentDigest: SHA_B, validUntil: FUTURE }, { objects, principal: { actorOwner: 'actor-risk' } }), true);

  // DeploymentRiskAssessmentIsValid: rejects expired, failed, pre-resume created, and stale dataAsOf assessments!
  assert.equal(await guards.DeploymentRiskAssessmentIsValid({ deployment: depRef, riskAssessment: { type: 'RiskAssessment', id: 'ra-expired' } }, { objects }), false);
  assert.equal(await guards.DeploymentRiskAssessmentIsValid({ deployment: depRef, riskAssessment: { type: 'RiskAssessment', id: 'ra-fail' } }, { objects }), false);
  assert.equal(await guards.DeploymentRiskAssessmentIsValid({ deployment: depRef, riskAssessment: { type: 'RiskAssessment', id: 'ra-pre-resume' } }, { objects }), false);
  assert.equal(await guards.DeploymentRiskAssessmentIsValid({ deployment: depRef, riskAssessment: { type: 'RiskAssessment', id: 'ra-stale-data' } }, { objects }), false);
  assert.equal(await guards.DeploymentRiskAssessmentIsValid({ deployment: depRef, riskAssessment: raRef }, { objects }), true);

  // DeploymentApproverIsIndependent (F-01): ignores spoofed governance:RequestResume receipt; rejects actor-op, empty caller,
  // missing requester log, pre-resume approval, wrong digest, expired approval; accepts fresh independent approval!
  assert.equal(await guards.DeploymentApproverIsIndependent({ deployment: depRef, riskApproval: apRef }, { objects, principal: { actorOwner: 'actor-op' } }), false);
  assert.equal(await guards.DeploymentApproverIsIndependent({ deployment: depRef, riskApproval: apRef }, { objects, principal: {} }), false);
  assert.equal(await guards.DeploymentApproverIsIndependent({ deployment: depRef, riskApproval: apRef }, { objects: mockObjects(baseRecords, {}), principal: { actorOwner: 'actor-risk' } }), false);
  assert.equal(await guards.DeploymentApproverIsIndependent({ deployment: depRef, riskApproval: { type: 'RiskApproval', id: 'ap-pre-resume' } }, { objects, principal: { actorOwner: 'actor-risk' } }), false);
  assert.equal(await guards.DeploymentApproverIsIndependent({ deployment: depRef, riskApproval: { type: 'RiskApproval', id: 'ap-wrong-digest' } }, { objects, principal: { actorOwner: 'actor-risk' } }), false);
  assert.equal(await guards.DeploymentApproverIsIndependent({ deployment: depRef, riskApproval: { type: 'RiskApproval', id: 'ap-expired' } }, { objects, principal: { actorOwner: 'actor-risk' } }), false);
  assert.equal(await guards.DeploymentApproverIsIndependent({ deployment: depRef, riskApproval: apRef }, { objects, principal: { actorOwner: 'actor-risk' } }), true);

  // RecordExecutionReceipt (F-01): rejects reserved governance:* operationId, reserved receiptId prefixes, and foundry:governance source.
  const { handlers } = register();
  for (const reserved of ['governance:RequestResume', 'GOVERNANCE:override', '  governance:anything']) {
    await assert.rejects(
      () => handlers.get('RecordExecutionReceipt')({ receiptId: 'r-forged', title: 'Forged', operationId: reserved, externalId: 'x', status: 'ok', observedAt: AFTER_RESUME, payloadDigest: SHA_A, verifiedSource: 'spoof' }, {}),
      /reserved/,
    );
  }
  for (const reservedId of ['rcpt:resume:dep-1:r5', 'rcpt:gov:deployment:dep-1:r5', 'rcpt:request:dep-1', 'governance:dep-1']) {
    await assert.rejects(
      () => handlers.get('RecordExecutionReceipt')({ receiptId: reservedId, title: 'Forged', operationId: 'monday:Fake', externalId: 'x', status: 'ok', observedAt: AFTER_RESUME, payloadDigest: SHA_A, verifiedSource: 'spoof' }, {}),
      /reserved/,
    );
  }
  await assert.rejects(
    () => handlers.get('RecordExecutionReceipt')({ receiptId: 'r-src', title: 'Forged', operationId: 'monday:Fake', externalId: 'x', status: 'ok', observedAt: AFTER_RESUME, payloadDigest: SHA_A, verifiedSource: 'foundry:governance' }, {}),
    /reserved/,
  );

  // Org-scoped StateLog (`actor: 'org:monday'`): requires authenticated `requestedBy` on StrategyDeployment (no synthetic ExecutionReceipt!); fails closed if missing.
  const orgLogs = {
    'StrategyDeployment:dep-1:stateLogs': [
      { type: 'StrategyDeploymentStateLog', id: '1', properties: { sequence: '1', action: 'RequestDeployment', newState: 'Requested', actor: 'org:monday', recordedAt: BEFORE_RESUME } },
      { type: 'StrategyDeploymentStateLog', id: '2', properties: { sequence: '2', action: 'RequestResume', newState: 'AwaitingPortfolioRisk', actor: 'org:monday', recordedAt: RESUME_AT } },
    ],
  };
  assert.equal(await guards.DeploymentApproverIsIndependent({ deployment: depRef, riskApproval: apRef }, { objects: mockObjects(baseRecords, orgLogs), principal: { actorOwner: 'actor-risk' } }), false);
  const orgWithRequester = mockObjects({
    ...baseRecords,
    'StrategyDeployment:dep-1': { ...baseRecords['StrategyDeployment:dep-1'], requestedBy: 'actor-op' },
  }, orgLogs);
  assert.equal(await guards.DeploymentApproverIsIndependent({ deployment: depRef, riskApproval: apRef }, { objects: orgWithRequester, principal: { actorOwner: 'actor-op' } }), false);
  assert.equal(await guards.DeploymentApproverIsIndependent({ deployment: depRef, riskApproval: apRef }, { objects: orgWithRequester, principal: { actorOwner: 'actor-risk' } }), true);

  // #3 & #10 & #11 & R2-M7: reject wrong snapshot, stale portfolioRevision, underfunded RiskApproval, and receipt belonging to another deployment!
  assert.equal(await guards.DeploymentRiskAssessmentIsValid({ deployment: depRef, riskAssessment: { type: 'RiskAssessment', id: 'ra-wrong-snap' } }, { objects }), false);
  assert.equal(await guards.DeploymentApproverIsIndependent({ deployment: depRef, riskApproval: { type: 'RiskApproval', id: 'ap-underfunded' } }, { objects, principal: { actorOwner: 'actor-risk' } }), false);
  assert.equal(await guards.DeploymentApproverIsIndependent({ deployment: depRef, riskApproval: { type: 'RiskApproval', id: 'ap-stale-rev' } }, { objects, principal: { actorOwner: 'actor-risk' } }), false);
  assert.equal(await guards.DeploymentIsAuthorizedForActivation({ deployment: depRef }, {
    objects: mockObjects({ ...baseRecords, 'StrategyDeployment:dep-1': { ...baseRecords['StrategyDeployment:dep-1'], approvalRef: 'ap-underfunded' } }, baseLinks),
  }), false);
  assert.equal(await guards.DeploymentIsAuthorizedForActivation({ deployment: depRef }, {
    objects: mockObjects({ ...baseRecords, 'StrategyDeployment:dep-1': { ...baseRecords['StrategyDeployment:dep-1'], approvalRef: 'ap-stale-rev' } }, baseLinks),
  }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Active', receiptId: 'rcpt-other-dep' }, { objects }), false);

  // DeploymentIsAuthorizedForActivation & DeploymentReconciliationIsValid (F-02): enforces expected status AND operation/domain per targetState!
  assert.equal(await guards.DeploymentIsAuthorizedForActivation({ deployment: depRef }, { objects }), true);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Active' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Unknown' }, { objects }), true);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Active', receiptId: 'rcpt-1' }, { objects }), true);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Active', receiptId: 'rcpt-fail' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Active', receiptId: 'rcpt-susp' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Active', receiptId: 'rcpt-colab-artifacts' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Active', receiptId: 'rcpt-susp-succeeded' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Active', receiptId: 'rcpt-susp-activated' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Suspended', receiptId: 'rcpt-susp' }, { objects }), true);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Suspended', receiptId: 'rcpt-1' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Suspended', receiptId: 'rcpt-colab-artifacts' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Suspended', receiptId: 'rcpt-act-succeeded' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Retired', receiptId: 'rcpt-ret' }, { objects }), true);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Retired', receiptId: 'rcpt-1' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Retired', receiptId: 'rcpt-colab-artifacts' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Retired', receiptId: 'rcpt-colab-cancel' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'Retired', receiptId: 'rcpt-act-succeeded' }, { objects }), false);
  assert.equal(await guards.DeploymentReconciliationIsValid({ deployment: depRef, targetState: 'BogusState', receiptId: 'rcpt-1' }, { objects }), false);

  // F-02: VerifyResearchEnvironment & BlockOrCancelDeployment reject wrong-status, generic 'succeeded', and cross-operation receipts.
  const runEdit = async (name, input, recordsMap) => {
    const fn = handlers.get(name);
    let write;
    await fn(input, { edit(res, cb) { write = cb; return res; } });
    await write({
      async read(ref) {
        const hit = recordsMap[`${ref.type}:${ref.id}`];
        if (!hit) throw new Error('Not found');
        return { ref, revision: 1, properties: hit };
      },
      async follow() { return []; },
      async link() {},
      async unlink() {},
      async edit() {},
    });
  };
  for (const badEnvRcpt of ['rcpt-fail', 'rcpt-colab-artifacts', 'rcpt-env-succeeded', 'rcpt-monday-ready']) {
    await assert.rejects(
      () => runEdit('VerifyResearchEnvironment', { environment: { type: 'ResearchEnvironmentInstance', id: 'env-1' }, targetState: 'Ready', receiptId: badEnvRcpt }, {
        'ResearchEnvironmentInstance:env-1': { state: 'Verifying' },
        [`ExecutionReceipt:${badEnvRcpt}`]: baseRecords[`ExecutionReceipt:${badEnvRcpt}`],
      }),
      /failed verification/,
      `VerifyResearchEnvironment must reject ${badEnvRcpt}`,
    );
  }
  await runEdit('VerifyResearchEnvironment', { environment: { type: 'ResearchEnvironmentInstance', id: 'env-1' }, targetState: 'Ready', receiptId: 'rcpt-env-ready' }, {
    'ResearchEnvironmentInstance:env-1': { state: 'Verifying' },
    'ExecutionReceipt:rcpt-env-ready': baseRecords['ExecutionReceipt:rcpt-env-ready'],
  });
  for (const badCancelRcpt of ['rcpt-1', 'rcpt-colab-artifacts', 'rcpt-colab-cancel', 'rcpt-act-succeeded', 'rcpt-susp-succeeded']) {
    await assert.rejects(
      () => runEdit('BlockOrCancelDeployment', { deployment: depRef, targetState: 'Retired', receiptId: badCancelRcpt }, {
        'StrategyDeployment:dep-1': { state: 'CancelRequested' },
        [`ExecutionReceipt:${badCancelRcpt}`]: baseRecords[`ExecutionReceipt:${badCancelRcpt}`],
      }),
      /failed verification/,
      `BlockOrCancelDeployment must reject ${badCancelRcpt}`,
    );
  }

  // Read-only governance inspection: spoofed governance:* receipt does NOT count as external receipt; real monday:* receipt does.
  const summary = await queries.InspectDeploymentReadiness({ deployment: depRef }, { objects });
  assert.deepEqual(summary, {
    deploymentId: 'dep-1', state: 'AwaitingApproval', desiredState: 'active', observedState: 'unknown',
    allocationApproved: true, riskPassed: true, approvalValid: true, hasExternalReceipt: false, governanceOnly: true,
  });
  const summaryWithRealRcpt = await queries.InspectDeploymentReadiness({ deployment: depRef }, {
    objects: mockObjects({ ...baseRecords, 'StrategyDeployment:dep-1': { ...baseRecords['StrategyDeployment:dep-1'], lastReceiptRef: 'rcpt-1' } }, baseLinks),
  });
  assert.equal(summaryWithRealRcpt.hasExternalReceipt, true);

  // IncidentCloseHasEvidence: closing RiskIncident requires review + verified receipt.
  const incObjs = mockObjects(
    {
      'RiskIncident:ri-1': { state: 'Verified' },
      'ExecutionReceipt:rcpt-1': baseRecords['ExecutionReceipt:rcpt-1'],
    },
    { 'RiskIncident:ri-1:receipts': [] },
  );
  assert.equal(await guards.IncidentCloseHasEvidence({ incident: { type: 'RiskIncident', id: 'ri-1' }, targetState: 'Closed', receiptId: 'rcpt-1' }, { objects: incObjs }), false);
  assert.equal(await guards.IncidentCloseHasEvidence({ incident: { type: 'RiskIncident', id: 'ri-1' }, targetState: 'Closed', review: 'Root cause fixed' }, { objects: incObjs }), false);
  assert.equal(await guards.IncidentCloseHasEvidence({ incident: { type: 'RiskIncident', id: 'ri-1' }, targetState: 'Closed', receiptId: 'rcpt-1', review: 'Root cause fixed' }, { objects: incObjs }), true);
});

test('Colab 7-op adapter enforces strict typed allowlist, output redaction, version verification, idempotency and readback', async () => {
  assert.deepEqual(COLAB_COMPUTE_OPERATIONS, [
    'AllocateCompute', 'PrepareResearchEnvironment', 'SubmitComputeJob',
    'ReadComputeJobStatus', 'CollectArtifacts', 'CancelComputeJob', 'ReleaseCompute',
  ]);

  // Allowlist rejects shell injection, unknown flags, leading-hyphen flag smuggling, path traversal, arbitrary exec/ssh/pay, and old fake flags.
  const allowed = allowListed(COLAB_COMPUTE_COMMANDS);
  assert.ok(allowed(['--config=/tmp/c.json', '--auth=adc', 'new', '-s', 'lease-01', '--gpu', 'T4']));
  assert.ok(allowed(['--config=/tmp/c.json', '--auth=adc', 'new', '-s', 'lease-01', '--gpu', 'T4', '--high-mem']));
  assert.ok(allowed(['--config=/tmp/c.json', '--auth=adc', 'exec', '-s', 'lease-01', '-f', '/tmp/setup.py', '--env', 'MONDAY_ENV_SPEC=env-1', '--env', `MONDAY_LOCKFILE_DIGEST=${SHA_A}`]));
  assert.ok(allowed(['--config=/tmp/c.json', '--auth=adc', 'exec', '-s', 'lease-01', '-f', '/tmp/job.py', '--env', 'MONDAY_JOB_ID=job-1', '--env', `MONDAY_SCRIPT_DIGEST=${SHA_A}`, '--env', `MONDAY_INPUT_DIGEST=${SHA_B}`]));
  assert.ok(allowed(['--config=/tmp/c.json', '--auth=adc', 'download', '-s', 'lease-01', 'results/metrics.txt', '/tmp/out/results/metrics.txt']));
  for (const bad of [
    ['--config=/tmp/c.json', '--auth=adc', 'new', '-s', 'lease-01;rm -rf /', '--gpu', 'T4'],
    ['--config=/tmp/c.json', '--auth=adc', 'new', '-s', '-x', '--gpu', 'T4'],
    ['--config=/tmp/c.json', '--auth=adc', 'new', '-s', 'lease-01', '--high-memory'],
    ['--config=/tmp/c.json', '--auth=adc', 'new', '-s', '--high-mem', '--gpu', 'T4'],
    ['--config=/tmp/c.json', '--auth=adc', 'exec', '-s', 'lease-01', '--env-spec', 'env-1', '--lockfile-digest', SHA_A],
    ['--config=/tmp/c.json', '--auth=adc', 'exec', '-s', 'lease-01', '-f', '/tmp/../etc/passwd', '--env', 'MONDAY_ENV_SPEC=env-1', '--env', `MONDAY_LOCKFILE_DIGEST=${SHA_A}`],
    ['--config=/tmp/c.json', '--auth=adc', 'run', '-s', 'lease-01', '--job-id', 'job-1', '--script-digest', SHA_A, '--input-digest', SHA_B],
    ['--config=/tmp/../etc/passwd', '--auth=adc', 'sessions'],
    ['--config=/tmp/c.json', '--auth=adc', 'download', '-s', 'lease-01', '--remote', 'a.txt', '--output', '/tmp/out'],
    ['--config=/tmp/c.json', '--auth=adc', 'download', '-s', 'lease-01', 'a/../b', '/tmp/out/b'],
    ['--config=/tmp/c.json', '--auth=adc', 'download', '-s', 'lease-01', 'a.txt', '/tmp/out/../escape'],
    ['--config=/tmp/c.json', '--auth=adc', 'ssh', '-s', 'lease-01'],
    ['--config=/tmp/c.json', '--auth=adc', 'pay'],
    ['--config=/tmp/c.json', '--auth=adc', 'exec', '-s', 'lease-01', 'bash -c id'],
    ['--config=/tmp/c.json', '--auth=adc', 'new', '-s', 'lease-01', '--gpu', 'INVALID'],
  ]) assert.equal(allowed(bad), false, `must reject: ${bad.join(' ')}`);

  // Input validation rejects traversal, leading hyphens, bad digests, bad script paths, bad accelerators.
  assert.throws(() => validateColabInput('CollectArtifacts', { session: 'lease-1', paths: ['../etc/passwd'] }), /Invalid relative artifact path/);
  assert.throws(() => validateColabInput('CollectArtifacts', { session: 'lease-1', paths: ['/etc/passwd'] }), /Invalid relative artifact path/);
  assert.throws(() => validateColabInput('AllocateCompute', { session: 'BAD_SESSION!', accelerator: 'T4', highMemory: false }), /valid session/);
  assert.throws(() => validateColabInput('AllocateCompute', { session: '-flag-smuggle', accelerator: 'T4', highMemory: false }), /valid session/);
  assert.throws(() => validateColabInput('PrepareResearchEnvironment', { session: 'lease-1', environmentSpecId: '--flag', lockfileDigest: SHA_A, scriptPath: '/tmp/setup.py' }), /Invalid environmentSpecId/);
  assert.throws(() => validateColabInput('PrepareResearchEnvironment', { session: 'lease-1', environmentSpecId: 'spec-1', lockfileDigest: 'short', scriptPath: '/tmp/setup.py' }), /SHA-256/);
  assert.throws(() => validateColabInput('PrepareResearchEnvironment', { session: 'lease-1', environmentSpecId: 'spec-1', lockfileDigest: SHA_A, scriptPath: 'relative.py' }), /scriptPath/);
  assert.throws(() => validateColabInput('SubmitComputeJob', { session: 'lease-1', jobId: '-job', scriptPath: '/tmp/job.py', scriptDigest: SHA_A, inputDigest: SHA_B }), /Invalid jobId/);
  assert.throws(() => validateColabInput('SubmitComputeJob', { session: 'lease-1', jobId: 'job-1', scriptPath: '/tmp/job.py', scriptDigest: SHA_A, inputDigest: 'bad' }), /SHA-256/);

  // Redaction removes emails, OAuth/Bearer/API tokens, and private keys.
  const raw = 'Email: trader@fund.example Bearer eyJhbGciOi.secret ya29.a0AfH6SM_token AIzaSyD12345678901234567890 sk-abcdefghijklmnop1234 -----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----';
  const redacted = redactOutput(raw);
  for (const leak of ['trader@fund.example', 'eyJhbGciOi', 'ya29.', 'AIzaSyD', 'sk-abcdef', 'BEGIN PRIVATE KEY']) {
    assert.ok(!redacted.includes(leak), `redacted output must not contain ${leak}`);
  }

  // Unverified CLI version (0.9.0) refuses execution.
  const wrongVersion = createColabComputeAdapter({
    exec: fixtureExec({ version: { stdout: 'Version: 0.9.0\n' } }),
    now: () => '2026-12-07T00:00:00.000Z',
  });
  await assert.rejects(() => wrongVersion.AllocateCompute({ session: 'lease-1', accelerator: 'T4', highMemory: false }), /verifiedWith 0\.8\.0/);

  // Full deterministic 7-operation lifecycle with stateful mock transport and real artifact file hashing.
  const tempArtifacts = mkdtempSync(join(tmpdir(), 'monday-colab-artifacts-'));
  try {
    const artifactBody = 'model-weights-v1\n';
    const artifactDigest = sha256Hex(artifactBody);
    const state = { allocated: false, jobStatus: 'idle', jobId: null };
    const exec = async (_program, args) => {
      const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
      if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
      if (cmd === 'sessions') {
        return {
          exitCode: 0,
          stdout: state.allocated ? '[lease-42] gpu-t4-s-mock42 | Hardware: T4 | Shape: STANDARD | Variant: GPU\n' : '[colab] No active sessions found on server.\n',
          stderr: '',
        };
      }
      if (cmd === 'new -s lease-42 --gpu T4') {
        state.allocated = true;
        return { exitCode: 0, stdout: 'Allocated for user@secret.invalid with Bearer ya29.secret_tok\n', stderr: '' };
      }
      if (cmd.startsWith('exec -s lease-42 -f /tmp/setup-env.py --env MONDAY_ENV_SPEC=env-1 --env MONDAY_LOCKFILE_DIGEST=')) {
        return { exitCode: 0, stdout: `Environment digest: ${SHA_A}\nSetup status: ready\n`, stderr: '' };
      }
      if (cmd === 'status -s lease-42') {
        return {
          exitCode: 0,
          stdout: `Status: ${state.jobStatus}\nLast execution: 2026-12-07T01:00:00.000Z\n${state.jobId ? `Job: ${state.jobId}\n` : ''}`,
          stderr: '',
        };
      }
      if (cmd === 'log -s lease-42') return { exitCode: 0, stdout: 'step 1 ok\n', stderr: '' };
      if (cmd.startsWith('exec -s lease-42 -f /tmp/run-job.py --env MONDAY_JOB_ID=job-7')) {
        state.jobStatus = 'running';
        state.jobId = 'job-7';
        return { exitCode: 0, stdout: 'Status: running\nExternal job: colab-job-7\n', stderr: '' };
      }
      if (cmd.startsWith('download -s lease-42 metrics.txt ')) {
        writeFileSync(join(tempArtifacts, 'metrics.txt'), artifactBody);
        return { exitCode: 0, stdout: `Downloaded metrics.txt\nSHA256: ${artifactDigest}\n`, stderr: '' };
      }
      if (cmd === 'restart-kernel -s lease-42') {
        state.jobStatus = 'idle';
        return { exitCode: 0, stdout: 'Kernel restarted\n', stderr: '' };
      }
      if (cmd === 'stop -s lease-42') {
        state.allocated = false;
        return { exitCode: 0, stdout: 'Stopped\n', stderr: '' };
      }
      if (cmd === 'usage') {
        return { exitCode: 0, stdout: 'Current balance: 2500.00 compute units\nUsage rate: 0.00/hr\nActive assignments: 0\n', stderr: '' };
      }
      return { exitCode: 1, stdout: '', stderr: `Unexpected command: ${cmd}` };
    };

    const adapter = createColabComputeAdapter({ exec, artifactDir: tempArtifacts, now: () => '2026-12-07T01:00:00.000Z' });

    // 1. AllocateCompute + idempotent reuse + redaction verification
    const alloc = await adapter.execute('AllocateCompute', { session: 'lease-42', accelerator: 'T4', highMemory: false });
    assert.equal(alloc.endpoint, 'gpu-t4-s-mock42');
    assert.match(alloc.receipt.payloadDigest, /^[a-f0-9]{64}$/);
    assert.ok(!JSON.stringify(alloc).includes('user@secret.invalid') && !JSON.stringify(alloc).includes('ya29.'));
    const allocAgain = await adapter.AllocateCompute({ session: 'lease-42', accelerator: 'T4', highMemory: false });
    assert.equal(allocAgain.endpoint, 'gpu-t4-s-mock42');
    await assert.rejects(() => adapter.AllocateCompute({ session: 'lease-42', accelerator: 'A100', highMemory: false }), /expected A100/);

    // 2. PrepareResearchEnvironment + mismatch rejection
    const envPrep = await adapter.PrepareResearchEnvironment({ session: 'lease-42', environmentSpecId: 'env-1', lockfileDigest: SHA_A, scriptPath: '/tmp/setup-env.py' });
    assert.equal(envPrep.environmentDigest, SHA_A);
    await assert.rejects(() => adapter.PrepareResearchEnvironment({ session: 'lease-42', environmentSpecId: 'env-1', lockfileDigest: SHA_B, scriptPath: '/tmp/setup-env.py' }), /digest mismatch/);

    // 3. SubmitComputeJob + idempotent reuse
    const job = await adapter.SubmitComputeJob({ session: 'lease-42', jobId: 'job-7', scriptPath: '/tmp/run-job.py', scriptDigest: SHA_A, inputDigest: SHA_B });
    assert.equal(job.status, 'running');
    const jobAgain = await adapter.SubmitComputeJob({ session: 'lease-42', jobId: 'job-7', scriptPath: '/tmp/run-job.py', scriptDigest: SHA_A, inputDigest: SHA_B });
    assert.equal(jobAgain.status, 'running');

    // 4. ReadComputeJobStatus
    const st = await adapter.ReadComputeJobStatus({ session: 'lease-42' });
    assert.equal(st.status, 'running');

    // 5. CollectArtifacts + real SHA-256 verification + undeclared digest rejection + symlink escape rejection (F-05)
    const collected = await adapter.CollectArtifacts({ session: 'lease-42', paths: ['metrics.txt'], expectedDigests: { 'metrics.txt': artifactDigest } });
    assert.deepEqual(collected.artifacts, [{ path: 'metrics.txt', sha256: artifactDigest }]);
    await assert.rejects(() => adapter.CollectArtifacts({ session: 'lease-42', paths: ['metrics.txt'], expectedDigests: { 'metrics.txt': SHA_C } }), /digest mismatch/);

    const outsideDir = mkdtempSync(join(tmpdir(), 'monday-colab-outside-'));
    try {
      const outsideFile = join(outsideDir, 'secret.txt');
      writeFileSync(outsideFile, 'outside-secret\n');
      symlinkSync(outsideFile, join(tempArtifacts, 'escape.txt'));
      symlinkSync(outsideDir, join(tempArtifacts, 'linked-dir'));
      const symAdapter = createColabComputeAdapter({
        exec: async (_p, args) => {
          const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
          if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.0\n', stderr: '' };
          if (cmd.startsWith('download ')) return { exitCode: 0, stdout: `SHA256: ${SHA_A}\n`, stderr: '' };
          return { exitCode: 1, stdout: '', stderr: 'unexpected' };
        },
        artifactDir: tempArtifacts,
        now: () => '2026-12-07T01:00:00.000Z',
      });
      await assert.rejects(() => symAdapter.CollectArtifacts({ session: 'lease-42', paths: ['escape.txt'], expectedDigests: { 'escape.txt': SHA_A } }), /symbolic link/);
      await assert.rejects(() => symAdapter.CollectArtifacts({ session: 'lease-42', paths: ['linked-dir/secret.txt'], expectedDigests: { 'linked-dir/secret.txt': SHA_A } }), /symbolic link/);
    } finally {
      rmSync(outsideDir, { recursive: true, force: true });
    }

    // 6. CancelComputeJob + idle readback + idempotent noop
    const canceled = await adapter.CancelComputeJob({ session: 'lease-42', jobId: 'job-7' });
    assert.equal(canceled.receipt.status, 'canceled');
    const canceledAgain = await adapter.CancelComputeJob({ session: 'lease-42', jobId: 'job-7' });
    assert.equal(canceledAgain.receipt.status, 'canceled');

    // 7. ReleaseCompute + disappearance readback + status unknown after release + idempotent noop
    const released = await adapter.ReleaseCompute({ session: 'lease-42' });
    assert.equal(released.receipt.status, 'released');
    assert.equal(released.usage.ratePerHour, 0);
    const afterReleaseStatus = await adapter.ReadComputeJobStatus({ session: 'lease-42' });
    assert.equal(afterReleaseStatus.status, 'unknown');
    const releasedAgain = await adapter.ReleaseCompute({ session: 'lease-42' });
    assert.equal(releasedAgain.receipt.status, 'released');
  } finally {
    rmSync(tempArtifacts, { recursive: true, force: true });
  }

  // Capability availability invariant via colabRows: unknown on version mismatch, unavailable without help/scopes.
  const whoami = 'Auth provider: adc\nEmail: x@example.com\nScopes:\n  - openid\n  - https://www.googleapis.com/auth/userinfo.email\n  - https://www.googleapis.com/auth/colaboratory\n';
  const help = 'Usage: colab new\n--tpu Supported: V5E1, V6E1.\n--gpu Supported: T4, L4, G4, H100, A100.\n';
  const mismatchRows = colabRows({ at: '2026-12-07T00:00:00.000Z', version: 'Version: 0.9.0\n', whoami, usage: 'Current balance: 10 compute units\nUsage rate: 0/hr\nActive assignments: 0\n', sessions: '[colab] No active sessions found on server.\n', help });
  assert.equal(mismatchRows.find(r => r.key === 'colab:AllocateCompute').properties.availabilityState, 'unknown');
});

test('venue and strategy registration keep source ownership and use their object schemas', async () => {
  const { handlers } = register();
  for (const [action, type, input] of [
    ['RegisterExecutionVenue', 'ExecutionVenue', {
      venueId: 'venue:chain:sample', title: 'Network', kind: 'chain', status: 'unknown', networkFamily: 'evm', chainId: 'eip155:1',
    }],
    ['RegisterExecutionVenue', 'ExecutionVenue', {
      venueId: 'venue:sample', title: 'Sample exchange', kind: 'exchange', status: 'unknown', exchangeModel: 'dex',
      chainId: 'eip155:8453', networkFamily: 'evm', protocolId: 'factory', deploymentVersion: 'v3',
      settlementChainId: 'eip155:1', settlementModel: 'on_chain', custodyModel: 'self_custody',
    }],
    ['RegisterStrategy', 'Strategy', { strategyId: 'strategy', title: 'Sample', owner: 'research', mevFamily: 'cex_dex' }],
  ]) {
    const ot = model.object(type);
    for (const field of Object.keys(input)) assert.deepEqual(model.action(action).parameters.properties[field], ot.properties[field].schema);
    let created;
    const context = { edit: (_, cb) => cb({ create: (ref, properties) => { created = model.parseObject(ref, properties); } }) };
    await handlers.get(action)(input, context);
    assert.deepEqual(created, input);
    await assert.rejects(handlers.get(action)({ ...input, [ot.primaryKey]: 'src:market:forbidden' }, context), /Single-writer/);
  }
});

test('failed public coverage creates one review and cannot grant research admission', async () => {
  const rule = AUTOMATE_RULES.find(r => r.name === 'ReviewFailedMarketCoverage');
  assert.deepEqual(rule.rule.query, { type: 'DataQualityReport', where: { title: 'Public market sample coverage', result: 'fail' } });
  const [{ action }] = rule.workflow.steps;
  assert.equal(action, 'ReviewMarketCoverage');
  const report = { type: 'DataQualityReport', id: 'quality:market:' + SHA_A };
  const snapshotId = 'src:market:snapshot:' + SHA_A;
  const request = { type: 'DataPreparationRequest', id: 'prepare' };
  const quality = { ...rule.rule.query.where, reportRef: 'sha256:' + SHA_A, datasetVersionRef: snapshotId };
  const snapshot = { datasetRef: 'dataset', hash: SHA_A };
  const records = { ['DataQualityReport:' + report.id]: quality, ['DatasetVersion:' + snapshotId]: snapshot,
    'DataPreparationRequest:prepare': { datasetRef: 'dataset' } };
  const objects = mockObjects(records);
  let writes = 0;
  objects.create = (ref, data) => {
    assert.equal(ref.type, 'OperationalReview');
    assert.equal(data.outcome, 'pending_review');
    assert.equal(data.deploymentRef, undefined);
    records[ref.type + ':' + ref.id] = model.parseObject(ref, data);
    writes++;
  };
  const review = () => register().handlers.get(action)({ report }, { edit: (_, cb) => cb(objects) });
  await review();
  await review();
  assert.equal(writes, 1);
  snapshot.hash = SHA_B;
  await assert.rejects(review(), /digest/);
  snapshot.hash = SHA_A;
  quality.result = 'pass';
  await assert.rejects(review(), /coverage evidence/);
  assert.equal(await guards.DataPrepResolutionIsValid({ request, qualityReportId: report.id, targetState: 'Accepted' }, { objects }), false);
});

test('a terminal paper window opens one pending review and no deployment, even on failed verification', async () => {
  const spec = AUTOMATE_RULES.find(r => r.name === 'ReviewPaperSessionEvidence');
  assert.deepEqual(spec.rule.query, { type: 'PaperSession', where: { phase: 'terminal' } });
  const [{ action }] = spec.workflow.steps;
  assert.equal(action, 'ReviewPaperSession');
  const session = { type: 'PaperSession', id: 'src:paper:session:' + SHA_A };
  const data = { phase: 'terminal', evidenceDigest: SHA_A, accepted: false, validScans: 5, scans: 100,
    startedAt: '2026-01-01T00:00:00Z', through: '2026-01-02T00:00:00Z' };
  const records = { ['PaperSession:' + session.id]: data };
  const graph = mockObjects(records);
  const linked = [];
  graph.link = edge => linked.push(edge);
  let writes = 0;
  graph.create = (ref, row) => {
    assert.deepEqual(ref, { type: 'OperationalReview', id: 'paper-review:' + SHA_A });
    assert.equal(row.outcome, 'pending_review');
    assert.equal(row.paperSessionRef, session.id);
    assert.equal(row.deploymentRef, undefined);
    assert.match(row.assessment, /rejected/);
    records[ref.type + ':' + ref.id] = model.parseObject(ref, row);
    writes++;
  };
  const review = () => register().handlers.get(action)({ session }, { edit: (_, cb) => cb(graph) });
  for (const change of [{ phase: 'observing' }, { evidenceDigest: 'c'.repeat(64) }, { through: data.startedAt }, { validScans: 0 }]) {
    records['PaperSession:' + session.id] = { ...data, ...change };
    await assert.rejects(review, /Incomplete or mismatched/);
  }
  records['PaperSession:' + session.id] = data;
  await review();
  await review();
  assert.equal(writes, 1);
  const ref = { type: 'OperationalReview', id: 'paper-review:' + SHA_A };
  assert.deepEqual(linked, [{ type: 'OperationalReviewPaperSession', from: ref, to: session }]);
  // Pre-existing reviews retain their original shape.
  delete records[ref.type + ':' + ref.id].paperSessionRef;
  await review();
  assert.equal(writes, 1);
  assert.equal(linked.length, 1);
  data.accepted = true;
  await assert.rejects(review, /Conflicting paper review/);
});
