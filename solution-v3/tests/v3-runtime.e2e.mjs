// MondayV3 end-to-end verification against real @mdn-foundry/engine@0.20.2 + PostgreSQL 17:
// 1. Boots `solution-v3/package` (`MondayV3 3.0.0`) with all 7 trading principals, `markedTypes`,
//    and all 6 declarative Automate rules (including the Interface-level `Reconcilable` rule).
// 2. Verifies declarative Actions (`CreateLearningDirective`, `CreateStudy`), native `classificationProperty`
//    & Bell-LaPadula MAC holdout isolation, fail-closed `PlanAddressesActiveDirectives` guard under write lock,
//    and Machinery `StudyStateLog` (`ProcessLog`) transitions.
// 3. Verifies real cross-type `ProcessLog` Interface query, JS `InspectProcessBottlenecks`, and real
//    DataFusion `ontology_sql` Function execution (`QueryProcessTransitions` + `/api/v2/ontologies/MondayV3/sql/query`).
// 4. Verifies native Foundry `Scenario` creation & four-eyes `SubmitScenarioReview` / `ApproveScenarioReview`.
// 5. Verifies real MDN-Apollo v0.7.0 `.tar.gz` archive packing (`packApolloV3Release`) -> Site Rollout Adapter
//    (`runApolloAdapter` apply + verify) -> native `install_solution_package` into an isolated Org/Ontology
//    namespace (`org:monday-v3-apollo` / `MondayV3Apollo`) with Automate parity & live `validate_action` probe.
//
// Runs on its own throwaway Compose project (`monday-foundry-v3-e2e`) and dedicated port (`3390`),
// avoiding ports 3391..3399 used by V1/V2 concurrent E2E suites and cleaning up in `after()`.
import assert from 'node:assert/strict';
import { holdTestSlot } from '../../scripts/test-slot.mjs';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { Client as McpClient, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { environment, ISSUER, TENANT } from '../../scripts/environment.mjs';
import {
  installMondayV3,
  loadBuiltMondayV3Package,
  packApolloV3Release,
  parseV3InstallArgs,
  reconcileMondayV3RoleGrants,
  runApolloAdapter,
} from '../../scripts/install-monday-v3.mjs';
import { unifiedClient } from '../../lib/foundry-target.mjs';
import { V3_AUTOMATE_RULES } from '../automate/rules.mjs';
import { buildV3OperationsSpec } from '../integrations/operations-config.mjs';
import { relateV3DomainRecords } from '../integrations/relate.mjs';
import { digestReplay, forwardFixture, syntheticReplay } from './cex-replay-fixture.mjs';

holdTestSlot();
const backups = mkdtempSync(join(tmpdir(), 'monday-v3-e2e-backups-'));
const env = environment(
  process.env.MONDAY_V3_E2E_PROJECT || 'monday-foundry-v3-e2e',
  Number(process.env.MONDAY_V3_E2E_PORT || 3390),
  { backups },
);

const SHA_CODE = 'a'.repeat(64);
const AT = '2026-12-16T08:00:00.000Z';

const psqlSuper = (database, query) => execFileSync('docker', [
  'exec', env.inspect('postgres').Id,
  'psql', '-U', 'postgres', '-d', database, '-v', 'ON_ERROR_STOP=1', '-qAtX', '-c', query,
], { encoding: 'utf8' }).trim();

let operator, research, evaluator, riskAgent, marketAgent;

before(async () => {
  env.reset({ quiet: true });
  await env.up({ quiet: true, solution: 'solution-v3/package' });
  [operator, research, evaluator, riskAgent, marketAgent] = await Promise.all([
    'operator', 'research-agent', 'independent-evaluator', 'portfolio-risk-agent', 'market-intelligence-agent',
  ].map(async (name) => unifiedClient({
    baseUrl: env.base,
    token: await env.token(name),
    organization: 'monday',
    ontology: 'MondayV3',
  })));
}, { timeout: 420_000 });

after(() => {
  env.reset({ quiet: true });
  rmSync(backups, { recursive: true, force: true });
});

async function seedGovernanceFixture(importer, source, key, properties, observedAt = AT) {
  const batch = await importer.service('submit_stream_batch', {
    source, stream: 'e2e-governance', batchId: randomUUID(), observedAt, rows: [{ key, properties }],
  });
  for (let i = 0; i < 60; i++) {
    const status = await importer.service('index_status', { id: batch.id });
    if (status.state === 'applied') return;
    assert.notEqual(status.state, 'failed', JSON.stringify(status));
    await new Promise(resolve => setTimeout(resolve, 150));
  }
  assert.fail('Missing fixture readback for ' + source);
}

async function seedEvaluationReport(importer, report, metrics = {}) {
  await seedGovernanceFixture(importer, 'EvaluationReportSource', report.reportId, {
    ...report, title: 'Synthetic independent evaluation for attestation',
    protocolVersion: 'monday.eval.v3.6', evaluatorRole: 'independent-evaluator', conclusion: 'meets_objectives',
    metrics: { tradeCount: 120, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 30, netReturnBps: 20,
      meanNetBps: 20, realizedSlippageBps: 2, tStat: 4, effectiveTrialCount: 1, deflatedSharpe: 0.9, ...metrics },
    costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
  });
}

test('Relation submission uses live domain grants and rejects mixed and foreign source types', async () => {
  for (const input of [
    { domain: 'Research' },
    { domain: 'Market', objectTypes: ['Market', 'Study'] },
    { domain: 'Research', objectTypes: ['Study'] },
    { domain: 'Market', objectTypes: ['Unknown'] },
  ]) {
    await assert.rejects(marketAgent.apply('RelateV3DomainRecords', input), err => err.status === 409);
  }
  const receipt = await marketAgent.apply('RelateV3DomainRecords', { domain: 'Market', objectTypes: ['Market'] });
  assert.deepEqual(JSON.parse(receipt.id), {
    domain: 'Market', linked: 0, unlinked: 0, missingTargetsCount: 0, missingTargetsSample: [],
  });
});

test('Agent stream writes, tombstones and cross-profile functions return HTTP 403', async () => {
  for (const [client, sources] of [
    [research, ['ValidationSplitSource', 'RiskPolicySource', 'EvaluationReportSource', 'TradingMandateSource',
      'PlaybookProgramSource', 'ExecutionReceiptSource']],
    [marketAgent, ['OpportunitySource', 'RiskPolicySource']],
  ]) {
    for (const source of sources) {
      const key = 'src:e2e:forbidden';
      for (const changes of [{ rows: [{ key, properties: {} }] }, { rows: [], deleted: [key] }]) {
        await assert.rejects(client.service('submit_stream_batch', {
          source, stream: 'e2e-denied', batchId: randomUUID(), observedAt: AT, ...changes,
        }), err => err.status === 403, source);
      }
    }
  }
  for (const fn of ['CompileMandateToRustBundle', 'InspectHoldoutWindow']) {
    await assert.rejects(marketAgent.call(fn, {}), err => err.status === 403, fn);
  }
});

test('Docker bootstrap persists both Automate onModified triggers', () => {
  const rules = JSON.parse(psqlSuper('monday', `
    SELECT json_object_agg(name, body->'onModified') FROM eigos_monday.object_rules
    WHERE ontology='MondayV3' AND name IN ('ReviewMarginBufferDrop', 'ReviewVenueApiSurfaceDrift')
  `));
  for (const name of ['ReviewMarginBufferDrop', 'ReviewVenueApiSurfaceDrift']) {
    assert.deepEqual(rules[name], V3_AUTOMATE_RULES.find(spec => spec.rule.name === name).rule.onModified);
  }
});

test('MondayV3 live declarative Actions, classificationProperty MAC isolation, submission guards, Machinery ProcessLog & real ontology_sql', { timeout: 180_000 }, async (t) => {
  // 1. Declarative CreateLearningDirective: one unmarked active directive + one SEALED_HOLDOUT directive.
  await operator.apply('CreateLearningDirective', {
    directiveId: 'gov:dir:v3-maker-only',
    title: 'VIP0 taker fees dominate sub-3m horizons',
    scope: 'crypto_perps',
    summary: 'Require passive maker quoting or >=15m horizon with explicit fee/slippage budget.',
    falsifiedClaim: 'VIP0 1m taker momentum clears 10bps round-trip cost.',
    recordedAt: AT,
    recordedBy: 'operator',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });

  await evaluator.apply('CreateLearningDirective', {
    directiveId: 'gov:dir:v3-sealed-holdout',
    title: 'Sealed November holdout diagnostic',
    scope: 'crypto_perps',
    summary: 'Holdout metric sealed from research agents.',
    falsifiedClaim: 'Holdout net Sharpe exceeded 1.0.',
    recordedAt: AT,
    recordedBy: 'independent-evaluator',
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    markings: ['SEALED_HOLDOUT'],
  });

  // research-agent MUST NOT see SEALED_HOLDOUT directive; independent-evaluator MUST see both.
  const researchDirectives = (await research.query({ type: 'LearningDirective', limit: 50 })).items;
  assert.deepEqual(researchDirectives.map((d) => d.ref.id), ['gov:dir:v3-maker-only']);
  const evalDirectives = (await evaluator.query({ type: 'LearningDirective', limit: 50 })).items;
  assert.equal(evalDirectives.length, 2);

  // 2. Governance CreateStudy (single-writer prefix guard + mandatory paradigm/axis/mode + Machinery FSM guard) -> generates real StudyStateLog (ProcessLog)!
  await assert.rejects(
    research.apply('CreateStudy', {
      studyId: 'src:study:forbidden-prefix',
      title: 'Forbidden Mirror Prefix Study',
      owner: 'research-agent',
      paradigm: 'hft_microstructure',
      hypothesisAxis: 'cost_decision_rule',
      researchAllocationMode: 'manual',
      problem: 'Must be rejected by CanCreateStudy.',
      targetMetric: 'net_sharpe_after_cost',
      targetThreshold: 1.2,
    }),
    (err) => err.status === 409,
    'CreateStudy must fail closed on src: mirror prefix',
  );
  await research.apply('CreateStudy', {
    studyId: 'gov:study:v3-maker-1',
    title: '15m Passive Maker Spread Study',
    owner: 'research-agent',
    paradigm: 'hft_microstructure',
    hypothesisAxis: 'cost_decision_rule',
    researchAllocationMode: 'manual',
    problem: 'Verify positive net markouts after VIP0 maker rebates on BTC/ETH perps.',
    targetMetric: 'net_sharpe_after_cost',
    targetThreshold: 1.2,
    addressedDirectiveRefs: ['gov:dir:v3-maker-only'],
  });
  await assert.rejects(
    research.apply('AdvanceStudyState', {
      study: { type: 'Study', id: 'gov:study:v3-maker-1' },
      toState: 'Concluded',
    }),
    (err) => err.status === 409,
    'AdvanceStudyState must reject illegal Proposed -> Concluded skip',
  );
  // Capture a time after creation and before a later state transition and review.
  const beforeChange = new Date().toISOString();
  await new Promise(resolve => setTimeout(resolve, 10));
  await research.apply('AdvanceStudyState', {
    study: { type: 'Study', id: 'gov:study:v3-maker-1' },
    toState: 'Planning',
  });

  const reviewId = 'gov:review:maker-history';
  await evaluator.apply('OpenOperationalReview', {
    reviewId, target: { type: 'Study', id: 'gov:study:v3-maker-1' },
    priority: 'P1', triggerCategory: 'exploratory_recheck', reason: 'Check post-fee maker spread.',
    impactedDecision: 'Plan review', verificationCondition: 'Inspect the original assumptions.',
  });
  const historical = await research.call('QueryResearchLabIndex', { asOf: beforeChange });
  const current = await research.call('QueryResearchLabIndex', {});
  const maker = index => index.studies.find(row => row.studyId === 'gov:study:v3-maker-1');
  assert.equal(maker(historical).state, 'Proposed');
  assert.deepEqual(maker(historical).openReviews, []);
  assert.equal(maker(current).state, 'Planning');
  assert.ok(maker(current).revision > maker(historical).revision);
  assert.deepEqual(maker(current).openReviews.map(row => row.reviewId), [reviewId]);

  // Send exactly the two reads allowed by the dual-pinned MDN-Agents connection.
  const mcp = new McpClient({ name: 'research-read-parity', version: '1.0.0' });
  const call = async (name, args) => {
    const reply = await mcp.callTool({ name, arguments: { organization: 'monday', ontology: 'MondayV3', ...args } });
    assert.ok(!reply.isError, reply.content[0]?.text);
    return JSON.parse(reply.content[0].text);
  };
  try {
    await mcp.connect(new StreamableHTTPClientTransport(new URL('/mcp/agent-core', env.base), {
      requestInit: { headers: { Authorization: 'Bearer ' + await env.token('research-agent') } },
    }));
    const studies = await call('query_ontology', {
      query: { type: 'Study', where: { studyId: maker(current).studyId }, limit: 1 },
    });
    const [study] = studies.items;
    assert.equal(study.ref.id, maker(current).studyId);
    assert.equal(study.revision, maker(current).revision);
    assert.equal(study.properties.state, maker(current).state);
    const index = await call('evaluate_ontology', { function: 'QueryResearchLabIndex', input: { asOf: beforeChange } });
    assert.deepEqual(maker(index), maker(historical));
  } finally {
    await mcp.close();
  }

  // 3. RegisterPlaybookProgram FAILS CLOSED (409) when omitting active directive; SUCCEEDS when addressing it.
  await assert.rejects(
    research.apply('RegisterPlaybookProgram', {
      programId: 'gov:prog:v3-bad-1',
      title: '15m Passive Maker Quoting Program (Missing Directive)',
      archetype: 'ContinuousQuoting',
      paradigm: 'hft_microstructure',
      strategyFamily: 'v3_15m_passive_maker',
      isBaselineAnchor: true,
      objective: 'Passive quoting without directive acknowledgment',
      codeDigest: SHA_CODE,
      legFailurePolicy: 'passive_flatten',
      addressedDirectiveRefs: [],
    }),
    (err) => err.status === 409 && /LearningDirective/i.test(err.message),
  );

  await research.apply('RegisterPlaybookProgram', {
    programId: 'gov:prog:v3-ok-1',
    title: '15m Passive Maker Quoting Program',
    archetype: 'ContinuousQuoting',
    paradigm: 'hft_microstructure',
    strategyFamily: 'v3_15m_passive_maker',
    isBaselineAnchor: true,
    objective: 'Uses passive post-only limit orders on 15m horizon with explicit maker/taker sensitivity.',
    codeDigest: SHA_CODE,
    legFailurePolicy: 'passive_flatten',
    addressedDirectiveRefs: ['gov:dir:v3-maker-only'],
  });
  // A baseline anchor still needs a verified report. Only the operator may feed it.
  const attestation = {
    program: { type: 'PlaybookProgram', id: 'gov:prog:v3-ok-1' },
    conclusion: 'meets_objectives',
    sealedEvaluationHash: 'c'.repeat(64),
    evidenceDigest: 'd'.repeat(64),
    attestedAt: AT,
  };
  await assert.rejects(evaluator.apply('RecordProgramEvaluationAttestation', attestation), err => err.status === 409);
  const report = {
    studyRef: 'gov:study:v3-maker-1', programRef: attestation.program.id,
    evidenceDigest: attestation.evidenceDigest, sealedEvaluationHash: attestation.sealedEvaluationHash, knownAt: AT,
  };
  const short = { type: 'EvaluationReport', id: 'src:eval:maker:short' };
  const equal = { type: 'EvaluationReport', id: 'src:eval:maker:equal' };
  const verified = { type: 'EvaluationReport', id: 'src:eval:maker:verified' };
  const score = evaluationReport => evaluator.call('EvaluateMultipleTestingGate', {
    study: { type: 'Study', id: report.studyRef }, program: attestation.program, evaluationReport,
  });
  await seedEvaluationReport(operator, { ...report, reportId: short.id }, { tradeCount: 40 });
  assert.deepEqual((await score(short)).reasons, ['insufficient_trade_count']);
  await assert.rejects(evaluator.apply('RecordProgramEvaluationAttestation', {
    ...attestation, evaluationReport: short,
  }), err => err.status === 409);
  await seedEvaluationReport(operator, { ...report, reportId: equal.id }, { tStat: 4, luckBarThreshold: 4 });
  const equalGate = await score(equal);
  assert.equal(equalGate.requiredTStatFloor, 4);
  assert.deepEqual(equalGate.reasons, ['t_stat_below_luck_bar']);
  await assert.rejects(evaluator.apply('RecordProgramEvaluationAttestation', {
    ...attestation, evaluationReport: equal,
  }), err => err.status === 409);
  await seedEvaluationReport(operator, { ...report, reportId: verified.id }, { tStat: 4.01, luckBarThreshold: 4 });
  assert.equal((await score(verified)).pass, true);
  await assert.rejects(evaluator.apply('RecordProgramEvaluationAttestation', attestation), err => err.status === 409);
  await evaluator.apply('RecordProgramEvaluationAttestation', { ...attestation, evaluationReport: verified });
  const attestedProg = (await research.query({ type: 'PlaybookProgram', where: { programId: 'gov:prog:v3-ok-1' } })).items[0];
  assert.equal(attestedProg.properties.sealedEvaluationConclusion, 'meets_objectives');
  assert.equal(attestedProg.properties.primaryEvaluationRef, verified.id);
  assert.equal(attestedProg.properties.sealedEvaluationHash, 'c'.repeat(64));
  assert.equal(attestedProg.properties.sealedEvaluationEvidenceDigest, 'd'.repeat(64));
  assert.equal(attestedProg.properties.codeDigest, SHA_CODE);
  await research.apply('AdvanceStudyState', {
    study: { type: 'Study', id: 'gov:study:v3-maker-1' },
    toState: 'AwaitingPlanApproval',
  });
  const studyAfter = (await research.query({ type: 'Study', where: { studyId: 'gov:study:v3-maker-1' } })).items[0];
  assert.equal(studyAfter.properties.state, 'AwaitingPlanApproval');

  // 4. Bell-LaPadula MAC check: `operator` holds SEALED_HOLDOUT and CAN read sealed directives,
  //    yet RegisterPlaybookProgram MUST NOT taint the unmarked PlaybookProgram.
  await operator.apply('CreateStudy', {
    studyId: 'gov:study:v3-mac-check',
    title: 'MAC Clean Study',
    owner: 'operator',
    paradigm: 'hft_microstructure',
    hypothesisAxis: 'calibration',
    researchAllocationMode: 'manual',
    problem: 'Confirm privileged operator does not taint unmarked program writes.',
    targetMetric: 'net_bps',
    targetThreshold: 2.0,
  });
  await operator.apply('AdvanceStudyState', {
    study: { type: 'Study', id: 'gov:study:v3-mac-check' },
    toState: 'Planning',
  });
  // Challenger in existing paradigm (`hft_microstructure`) omitting baselineProgramRef MUST fail closed (409)
  await assert.rejects(
    operator.apply('RegisterPlaybookProgram', {
      programId: 'gov:prog:v3-missing-baseline',
      title: 'Missing Baseline Ref Challenger',
      archetype: 'ContinuousQuoting',
      paradigm: 'hft_microstructure',
      strategyFamily: 'v3_15m_passive_maker',
      objective: 'Should fail closed because gov:prog:v3-ok-1 already exists in hft_microstructure.',
      codeDigest: SHA_CODE,
      legFailurePolicy: 'passive_flatten',
      addressedDirectiveRefs: ['gov:dir:v3-maker-only'],
    }),
    (err) => err.status === 409,
    'RegisterPlaybookProgram must reject challenger omitting baselineProgramRef when paradigm baseline exists',
  );
  await operator.apply('RegisterPlaybookProgram', {
    programId: 'gov:prog:v3-mac-ok',
    title: 'MAC Clean Passive Quoting Program',
    archetype: 'ContinuousQuoting',
    paradigm: 'hft_microstructure',
    strategyFamily: 'v3_15m_passive_maker',
    baselineProgramRef: 'gov:prog:v3-ok-1',
    objective: 'Addresses visible unmarked directives without reading SEALED_HOLDOUT rows.',
    codeDigest: SHA_CODE,
    legFailurePolicy: 'passive_flatten',
    addressedDirectiveRefs: ['gov:dir:v3-maker-only'],
  });

  // 5. Cross-type ProcessLog Interface query + JS InspectProcessBottlenecks
  const processLogs = (await operator.query({ type: 'ProcessLog', limit: 50 })).items;
  assert.ok(processLogs.length >= 2, `Expected >=2 ProcessLog entries from Study transitions, got ${processLogs.length}`);

  const bottleneckReport = await operator.call('InspectProcessBottlenecks', {});
  assert.ok(bottleneckReport.totalLogs >= 2);
  assert.ok(bottleneckReport.stateChanges >= 2);

  // 6. Contract 3 ExecutionReceiptIsVerified guard (fail-closed on forged governance prefix)
  //    + live EvidenceBacked Interface query & InspectEvidenceLineage!
  const SHA_RECEIPT = 'b'.repeat(64);
  await assert.rejects(
    operator.apply('RecordExecutionReceipt', {
      receiptId: 'rcpt:v3-forged-1',
      title: 'Forged Governance Receipt',
      operationId: 'governance:ActivateStrategy',
      externalId: 'fake:1',
      providerRef: 'monday-runtime',
      status: 'activated',
      sequence: 1,
      observedAt: AT,
      payloadDigest: SHA_RECEIPT,
      verifiedSource: 'monday-executor',
    }),
    (err) => err.status === 409,
    'RecordExecutionReceipt must fail closed on forged governance: operationId prefix',
  );
  const receiptInput = {
    receiptId: 'rcpt:v3-live-1',
    title: 'Verified Host Activation Receipt',
    operationId: 'monday-executor:ActivateStrategy',
    externalId: 'monday:v3:e2e-1',
    providerRef: 'monday-runtime',
    status: 'activated',
    sequence: 1,
    observedAt: AT,
    payloadDigest: SHA_RECEIPT,
    verifiedSource: 'monday-executor',
  };
  await operator.apply('RecordExecutionReceipt', receiptInput);
  const evidenceItems = (await operator.query({ type: 'EvidenceBacked', where: { evidenceDigest: SHA_RECEIPT }, limit: 20 })).items;
  assert.deepEqual(evidenceItems.map((i) => `${i.ref.type}:${i.ref.id}`), ['ExecutionReceipt:rcpt:v3-live-1']);
  const lineage = await operator.call('InspectEvidenceLineage', { digest: SHA_RECEIPT });
  assert.equal(lineage.matchCount, 1);
  assert.equal(lineage.records[0].type, 'ExecutionReceipt');

  const receiptId = 'rcpt:v3-evidence-1';
  const evidenceDigest = 'e'.repeat(64);
  await assert.rejects(operator.apply('RecordExecutionReceipt', {
    ...receiptInput, receiptId, evidenceDigest: evidenceDigest.toUpperCase(),
  }), err => [400, 409, 422].includes(err.status));
  const record = fields => operator.apply('RecordExecutionReceipt', { ...receiptInput, receiptId, ...fields });
  const readReceipt = async () => (await operator.query({ type: 'ExecutionReceipt', where: { receiptId } })).items[0];
  await record({ evidenceDigest });
  const stored = await readReceipt();
  assert.equal(stored.properties.payloadDigest, SHA_RECEIPT);
  assert.equal(stored.properties.evidenceDigest, evidenceDigest);
  await record({ evidenceDigest });
  await assert.rejects(record({ evidenceDigest: 'f'.repeat(64) }));
  const replayed = await readReceipt();
  assert.equal(replayed.revision, stored.revision);
  assert.deepEqual(replayed.properties, stored.properties);

  // 7. Published ontology_sql Function routing check (executes on DataFusion kernel when present;
  //    in minimal Node-only local Docker image without native kernel binary, engine explicitly reports 503).
  const liveRawDef = await operator.service('raw_definition', {});
  const sqlFnDef = liveRawDef.functionTypes.find((f) => f.apiName === 'QueryProcessTransitions');
  assert.equal(sqlFnDef?.implementation?.kind, 'ontology_sql');
  try {
    const sqlFnResult = await operator.call('QueryProcessTransitions', {});
    assert.ok(Array.isArray(sqlFnResult.rows) && sqlFnResult.rows.length >= 2);
    t.diagnostic('QueryProcessTransitions ran in the DataFusion Query Kernel');
  } catch (err) {
    assert.equal(err.status, 503, `Unexpected ontology_sql error: ${err.message}`);
    assert.match(err.message, /DataFusion Query Kernel/i);
    t.diagnostic('The isolated engine reported DataFusion Query Kernel unavailable (503)');
  }
});

test('MondayV3 live native Scenario review workflow (create -> SubmitScenarioReview -> ApproveScenarioReview)', { timeout: 120_000 }, async () => {
  const riskToken = await env.token('portfolio-risk-agent');
  const createResp = await fetch(`${env.base}/ontology/scenarios`, {
    method: 'POST',
    headers: { authorization: `Bearer ${riskToken}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      requestId: randomUUID(),
      name: 'V3 Counterfactual Allocation Trial',
      description: 'Compare 10% vs 15% BTC perp allocation ceiling under stressed slippage.',
      organizationId: 'monday',
      ontology: 'MondayV3',
    }),
  });
  assert.equal(createResp.ok, true, `POST /ontology/scenarios failed: ${createResp.status} ${await createResp.clone().text()}`);
  const scenario = await createResp.json();
  assert.ok(scenario.id, 'Scenario id must be returned');

  const evaluatorOwner = digest([ISSUER, TENANT, 'independent-evaluator']);
  // Unapproved draft scenario MUST fail closed on ApplyMandateScenario (ScenarioIsApprovedForMerge)
  await assert.rejects(
    riskAgent.apply('ApplyMandateScenario', {
      scenario: scenario.id,
      expectedRevision: scenario.revision,
    }),
    (err) => err.status === 409,
    'ApplyMandateScenario must reject unapproved draft scenario',
  );

  const submitted = await riskAgent.apply('SubmitScenarioReview', {
    id: scenario.id,
    revision: scenario.revision,
    reviewers: [evaluatorOwner],
  });
  assert.ok(submitted);

  const review = await evaluator.service('inspect_scenario_review', { id: scenario.id });
  assert.match(review.snapshot, /^[a-f0-9]{64}$/);

  await evaluator.apply('ApproveScenarioReview', {
    id: scenario.id,
    revision: review.revision,
    snapshot: review.snapshot,
  });
  // Approved scenario now passes ScenarioIsApprovedForMerge and merges cleanly!
  await riskAgent.apply('ApplyMandateScenario', {
    scenario: scenario.id,
    expectedRevision: review.revision,
  });
});

test('Risk agent can tighten immediately but increases require an independently approved Scenario', async () => {
  const policyId = 'gov:risk:four-eyes';
  const riskPolicy = { type: 'RiskPolicy', id: policyId };
  await seedGovernanceFixture(operator, 'RiskPolicySource', policyId, {
    policyId, title: 'Isolated governance test', version: 'v1', scope: 'test', authority: 'test',
    allowLiveExecution: true, maxOrderNotionalUsd: 100,
  });
  const read = async () => (await riskAgent.query({ type: 'RiskPolicy', where: { policyId } })).items[0];
  const first = { riskPolicy, expectedRevision: (await read()).revision, version: 'v2' };
  // XS uses maxAbsDeltaUsd or the current order cap. There is no separate symbol cap input.
  await assert.rejects(riskAgent.apply('UpdateRiskPolicy', {
    ...first, maxSingleSymbolNotionalUsd: 750,
  }), err => err.status === 400);
  for (const dailyKillSwitchPct of [-100, 1]) {
    await assert.rejects(riskAgent.apply('UpdateRiskPolicy', { ...first, dailyKillSwitchPct }), err => err.status === 400);
  }
  for (const change of [{ maxSlippageBps: 25 }, { maxAbsDeltaUsd: 750 }, { maxAbsGammaUsd: 1 }, { dailyKillSwitchPct: -5 }]) {
    await assert.rejects(riskAgent.apply('UpdateRiskPolicy', { ...first, ...change }), err => err.status === 409);
  }
  await riskAgent.apply('UpdateRiskPolicy', {
    ...first, allowLiveExecution: false, maxOrderNotionalUsd: 50, minMarginBufferRatio: 2, maxSlippageBps: 10,
    dailyKillSwitchPct: -1,
  });
  const tightened = await read();
  assert.equal(tightened.properties.allowLiveExecution, false);
  assert.equal(tightened.properties.maxOrderNotionalUsd, 50);
  assert.equal(tightened.properties.minMarginBufferRatio, 2);
  assert.equal(tightened.properties.maxSlippageBps, 10);
  assert.equal(tightened.properties.dailyKillSwitchPct, -1);
  await riskAgent.apply('UpdateRiskPolicy', {
    riskPolicy, expectedRevision: tightened.revision, version: 'v3', dailyKillSwitchPct: 0,
  });
  const zero = await read();
  assert.equal(zero.properties.dailyKillSwitchPct, 0);
  const next = { riskPolicy, expectedRevision: zero.revision, version: 'v4' };
  for (const change of [{ allowLiveExecution: true }, { maxOrderNotionalUsd: 75 }, { minMarginBufferRatio: 1 },
    { dailyKillSwitchPct: -5 }]) {
    await assert.rejects(riskAgent.apply('UpdateRiskPolicy', { ...next, ...change }), err => err.status === 409);
  }

  const token = await env.token('portfolio-risk-agent');
  const post = async (path, body) => {
    const response = await fetch(env.base + path, {
      method: 'POST', headers: { authorization: 'Bearer ' + token, 'content-type': 'application/json' },
      body: JSON.stringify({ ...body, requestId: randomUUID(), ontology: 'MondayV3' }),
    });
    assert.ok(response.ok, await response.clone().text());
    return response.json();
  };
  const { id } = await post('/ontology/scenarios', { name: 'Review test risk cap', organizationId: 'monday' });
  await post('/ontology/actions', { action: 'UpdateRiskPolicy', organization: 'monday', scenarioId: id,
    input: { ...next, allowLiveExecution: true, maxOrderNotionalUsd: 75, maxAbsGammaUsd: 1, dailyKillSwitchPct: -5 } });
  const { revision } = (await riskAgent.query({ type: 'OntologyScenario', where: { id } })).items[0].properties;
  const merge = expectedRevision => riskAgent.apply('ApplyRiskPolicyScenario', { scenario: id, expectedRevision });
  await assert.rejects(merge(revision), err => err.status === 409);
  await riskAgent.apply('SubmitScenarioReview', { id, revision, reviewers: [digest([ISSUER, TENANT, 'independent-evaluator'])] });
  const review = await evaluator.service('inspect_scenario_review', { id });
  const vote = { id, revision: review.revision, snapshot: review.snapshot, decision: {
    reason: 'Approve the reviewed test limit', alternative: 'Keep the tighter limit',
    rejectedBecause: 'Testing the approved mirror change', expectedMetrics: { maxDrawdownPct: 1 },
  } };
  await assert.rejects(riskAgent.apply('ApproveScenarioReview', vote));
  assert.equal((await read()).revision, zero.revision);
  await evaluator.apply('ApproveScenarioReview', vote);
  await merge(review.revision);
  const merged = await read();
  assert.equal(merged.properties.allowLiveExecution, true);
  assert.equal(merged.properties.maxOrderNotionalUsd, 75);
  assert.equal(merged.properties.maxAbsGammaUsd, 1);
  assert.equal(merged.properties.dailyKillSwitchPct, -5);
});

test('MondayV3 MDN-Apollo v0.7.0 pack -> Site Rollout Adapter apply/verify -> isolated namespace MondayV3Apollo', { timeout: 240_000 }, async () => {
  const packDir = mkdtempSync(join(tmpdir(), 'monday-v3-apollo-e2e-'));
  const operatorOwner = digest([ISSUER, TENANT, 'operator']);
  try {
    // 1. Pack a real content-addressed MDN-Apollo v0.7.0 archive targeting the isolated namespace `MondayV3Apollo`.
    const packed = packApolloV3Release({
      outDir: packDir,
      customerId: 'monday-v3-apollo',
      organizationId: 'monday-v3-apollo',
      ontologyId: 'MondayV3Apollo',
      channel: 'rc',
    });

    // Grant control-plane installation rights on fresh `MondayV3Apollo` inside this throwaway Postgres ONLY.
    psqlSuper('monday', `
      GRANT INSERT, UPDATE ON eigos_monday.ontology, eigos_monday.releases, eigos_monday.bundle_activation_receipts TO monday_runtime;
      INSERT INTO eigos_monday.resource_grants(subject, resource, permission) VALUES
        ('${operatorOwner}', 'MondayV3Apollo', 'view_definition'),
        ('${operatorOwner}', 'MondayV3Apollo', 'edit_definition'),
        ('${operatorOwner}', 'MondayV3Apollo', 'manage_definition'),
        ('${operatorOwner}', 'MondayV3', 'manage_definition')
      ON CONFLICT DO NOTHING;
      INSERT INTO eigos_monday.resource_grants(subject, resource, permission)
        SELECT subject, replace(resource, 'MondayV3/', 'MondayV3Apollo/'), permission
        FROM eigos_monday.resource_grants
        WHERE subject = '${operatorOwner}' AND resource LIKE 'MondayV3/%'
      ON CONFLICT DO NOTHING;
      UPDATE eigos_monday.security_epoch SET epoch = epoch + 1 WHERE singleton = true;
    `);

    const opToken = await env.token('operator');
    const getClient = async () => unifiedClient({
      baseUrl: env.base,
      token: opToken,
      organization: 'monday-v3-apollo',
      ontology: 'MondayV3Apollo',
    });

    // 2. Execute MDN-Apollo Site Rollout Adapter `apply` with verified archive SHA-256.
    const applyOpts = parseV3InstallArgs([
      '--foundry-url', env.base,
      '--env-project', env.project,
      '--port', String(env.port),
      '--org', 'monday-v3-apollo',
      '--ontology', 'MondayV3Apollo',
      '--customer', 'monday-v3-apollo',
      '--token', opToken,
      '--apollo-adapter', 'apply', 'monday-v3-e2e-site', packed.archiveSha256, packed.archivePath,
    ]);
    const applied = await runApolloAdapter(applyOpts, { getClient });
    assert.equal(applied.target, 'monday-v3-e2e-site');
    assert.equal(applied.digest, packed.archiveSha256);
    assert.equal(applied.installation.projection, 'MondayV3Apollo');
    assert.equal(applied.installation.components['monday-v3'], '3.20.3');
    assert.equal(applied.manifest.action, 'install');
    assert.equal(applied.manifest.verification.ok, true, JSON.stringify(applied.manifest.verification.checks));
    assert.equal(applied.manifest.automate.workflowsSaved, V3_AUTOMATE_RULES.length);
    assert.equal(applied.manifest.automate.rulesSaved, V3_AUTOMATE_RULES.length);
    assert.equal(applied.manifest.operations.savedObjectSets.created, 15);
    assert.equal(applied.manifest.operations.objectViews.saved, 37);
    assert.equal(applied.manifest.operations.semanticSearchIndexes.configured, 5);
    assert.equal(applied.manifest.operations.editPolicies.configured, 1);
    assert.equal(applied.manifest.operations.editPolicies.propertyPoliciesSupported, true);

    // 3. Execute MDN-Apollo Site Rollout Adapter `verify` (read-only readback).
    const verifyOpts = parseV3InstallArgs([
      '--foundry-url', env.base,
      '--env-project', env.project,
      '--port', String(env.port),
      '--org', 'monday-v3-apollo',
      '--ontology', 'MondayV3Apollo',
      '--customer', 'monday-v3-apollo',
      '--token', opToken,
      '--apollo-adapter', 'verify', 'monday-v3-e2e-site', packed.archiveSha256, packed.archivePath,
    ]);
    const verified = await runApolloAdapter(verifyOpts, { getClient });
    assert.equal(verified.manifest.action, 'verify-only');
    assert.equal(verified.manifest.verification.ok, true, JSON.stringify(verified.manifest.verification.checks));

    // 4. Idempotent re-run via installMondayV3 -> noop-already-installed with 0 Automate revisions bumped.
    const rerun = await installMondayV3(parseV3InstallArgs([
      '--foundry-url', env.base,
      '--org', 'monday-v3-apollo',
      '--ontology', 'MondayV3Apollo',
      '--customer', 'monday-v3-apollo',
      '--token', opToken,
    ]), { getClient });
    assert.equal(rerun.action, 'noop-already-installed');
    assert.equal(rerun.automate.workflowsSaved, 0);
    assert.equal(rerun.automate.rulesSaved, 0);
    assert.equal(rerun.automate.unchanged, V3_AUTOMATE_RULES.length);
    assert.equal(rerun.operations.savedObjectSets.created, 0);
    assert.equal(rerun.operations.savedObjectSets.unchanged, 15);
    assert.equal(rerun.operations.objectViews.saved, 0);
    assert.equal(rerun.operations.objectViews.unchanged, 37);
    assert.equal(rerun.operations.semanticSearchIndexes.configured, 0);
    assert.equal(rerun.operations.semanticSearchIndexes.unchanged, 5);
    assert.equal(rerun.verification.ok, true);

    // 5. Verify live semantic_index + semantic_search with zero-egress embedTextLocal!
    const apolloClient = await getClient();
    await apolloClient.apply('CreateLearningDirective', {
      directiveId: 'gov:dir:e2e-semantic-corridor',
      title: '跨链充提通道暂停复核约束',
      scope: 'cross_arb_carry',
      summary: 'Binance 与 BSC 之间充提通道暂停时禁止自动追加跨所套利本金。',
      falsifiedClaim: '假设跨所库存随时可以零时延划转补血。',
      recordedAt: AT,
      recordedBy: 'operator',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    });
    await apolloClient.service('semantic_index', {
      name: 'LearningDirectiveSummary',
      objects: [{ type: 'LearningDirective', id: 'gov:dir:e2e-semantic-corridor' }],
    });
    const semRes = await apolloClient.service('semantic_search', {
      name: 'LearningDirectiveSummary',
      text: 'BSC 跨链通道暂停禁止追加套利资金',
      limit: 5,
    });
    assert.ok(
      semRes.items.some((item) => item.object?.ref?.id === 'gov:dir:e2e-semantic-corridor' && item.score > 0.3),
      `Expected semantic hit, got ${JSON.stringify(semRes)}`,
    );

    // 6. Verify MondayV3 3.4.0 VenueApiSurface + VenueApiChangeNotice live Stream Proxy ingestion,
    //    real DataFusion ontology_sql (`QueryOpenVenueApiChanges`), fail-closed `RecordVenueApiNoticeTriage`,
    //    polymorphic `OpenOperationalReview`, and `InspectVenueApiImpact` blast-radius query!
    const { syncVenueApiWatchToFoundry } = await import('../integrations/venue-api-watch.mjs');
    const venueBatch = await apolloClient.service('submit_stream_batch', {
      source: 'ExecutionVenueSource',
      stream: 'e2e-venues',
      observedAt: AT,
      batchId: 'e2e-venues-1',
      mode: 'stream',
      rows: [
        {
          key: 'src:market:polymarket',
          properties: {
            venueId: 'src:market:polymarket',
            title: 'Polymarket',
            venueCode: 'polymarket',
            kind: 'prediction_clob',
            exchangeModel: 'hybrid',
            timeRegime: 'continuous_clob',
            status: 'active',
          },
        },
        {
          key: 'src:market:binance',
          properties: {
            venueId: 'src:market:binance',
            title: 'Binance',
            venueCode: 'binance',
            kind: 'exchange',
            exchangeModel: 'cex',
            timeRegime: 'continuous_clob',
            status: 'active',
          },
        },
        {
          key: 'src:market:bybit',
          properties: {
            venueId: 'src:market:bybit',
            title: 'Bybit',
            venueCode: 'bybit',
            kind: 'exchange',
            exchangeModel: 'cex',
            timeRegime: 'continuous_clob',
            status: 'active',
          },
        },
      ],
    });
    for (let i = 0; i < 60; i += 1) {
      const st = await apolloClient.service('index_status', { id: venueBatch.id });
      if (st.state === 'applied') break;
      await new Promise((r) => setTimeout(r, 200));
    }

    const e2eNoticeId = 'src:api-notice:polymarket:e2edec18nex00001';
    const e2eSurfaceId = 'src:api-surface:polymarket:predictions-changelog';
    const watchReport = {
      observedAt: AT,
      surfaces: [{
        surfaceId: e2eSurfaceId,
        title: 'Polymarket Predictions 官方变更日志',
        venueRef: 'src:market:polymarket',
        surfaceKey: 'predictions-changelog',
        sourceKind: 'changelog_md',
        impactScope: 'prediction_clob',
        sourceUrl: 'https://docs.polymarket.com/changelog/predictions.md',
        contractVersion: 'protocol-v2-nex-2026-12',
        consumerCrates: ['hft-data-adapter-polymarket', 'hft-execution-adapter-polymarket'],
        consumerServices: ['polymarket-market-recorder', 'hft-live'],
        driftStatus: 'breaking_pending',
        lastObservedDigest: SHA_CODE,
        lastCheckedAt: AT,
        sourceSystem: 'venue-api-watch:polymarket',
      }],
      notices: [{
        noticeId: e2eNoticeId,
        title: 'Polymarket: Dec 18 Empty Order Book Hash',
        venueRef: 'src:market:polymarket',
        surfaceRef: e2eSurfaceId,
        externalNoticeId: 'pm-cl:2026-12-09:e2e-dec18',
        noticeKind: 'api_breaking',
        impactScope: 'prediction_clob',
        severity: 'breaking_live',
        mitigationStatus: 'open',
        publishedAt: '2026-12-09T00:00:00.000Z',
        detectedAt: AT,
        effectiveAt: '2026-12-18T15:00:00.000Z',
        sourceUrl: 'https://docs.polymarket.com/changelog/predictions.md',
        evidenceDigest: SHA_CODE,
        sourceSystem: 'venue-api-watch:polymarket',
        summary: 'Empty hash on NEX snapshots requires sequence tracking.',
        affectedCrates: ['hft-data-adapter-polymarket', 'hft-execution-adapter-polymarket'],
        affectedServices: ['hft-live'],
      }],
    };
    const unselectedNoticeId = 'src:api-notice:polymarket:e2e-control';
    watchReport.notices.push({
      ...watchReport.notices[0],
      noticeId: unselectedNoticeId,
      externalNoticeId: 'pm-cl:2026-12-09:e2e-control',
      severity: 'info',
      mitigationStatus: 'verified',
    });
    const syncReceipt = await syncVenueApiWatchToFoundry(apolloClient, watchReport, { relateOperationsDomain: false });
    assert.equal(syncReceipt.surfacesSubmitted, 1);
    assert.equal(syncReceipt.noticesSubmitted, 2);
    assert.equal(syncReceipt.relatedDomain, null);

    const queriedNotice = (await apolloClient.query({ type: 'VenueApiChangeNotice', where: { noticeId: e2eNoticeId }, limit: 10 })).items;
    assert.equal(queriedNotice.length, 1);
    assert.equal(queriedNotice[0].properties.severity, 'breaking_live');

    const noticeLinks = async (id) => {
      const ref = { type: 'VenueApiChangeNotice', id };
      const venue = await apolloClient.linked(ref, 'venue', 'ExecutionVenue');
      const surface = await apolloClient.linked(ref, 'surface', 'VenueApiSurface');
      return [...venue, ...surface].map((item) => item.ref.id);
    };
    const expectedLinks = ['src:market:polymarket', e2eSurfaceId];
    assert.deepEqual(await noticeLinks(e2eNoticeId), []);
    assert.deepEqual(await noticeLinks(unselectedNoticeId), []);
    const selectedNotice = { domain: 'Operations', objectTypes: ['VenueApiChangeNotice'], objectIds: [e2eNoticeId] };
    await apolloClient.apply('RelateV3DomainRecords', {
      ...selectedNotice, relationNames: ['venue'], additionsOnly: true,
    });
    assert.deepEqual(await noticeLinks(e2eNoticeId), ['src:market:polymarket']);
    assert.deepEqual(await noticeLinks(unselectedNoticeId), []);
    const related = await apolloClient.apply('RelateV3DomainRecords', selectedNotice);
    assert.equal(related.type, 'OperationalReview');
    assert.deepEqual(JSON.parse(related.id), {
      domain: 'Operations', linked: 1, unlinked: 0, missingTargetsCount: 0, missingTargetsSample: [],
    });
    assert.deepEqual(await noticeLinks(e2eNoticeId), expectedLinks);
    assert.deepEqual(await noticeLinks(unselectedNoticeId), []);
    await assert.rejects(apolloClient.apply('RelateV3DomainRecords', {
      ...selectedNotice, objectIds: ['src:api-notice:missing'],
    }), (error) => error.status === 404);
    await assert.rejects(apolloClient.apply('RelateV3DomainRecords', {
      ...selectedNotice, objectIds: [],
    }), (error) => error.status === 400);
    assert.deepEqual(await noticeLinks(unselectedNoticeId), []);
    await apolloClient.apply('RelateV3DomainRecords', { domain: 'Operations' });
    assert.deepEqual(await noticeLinks(unselectedNoticeId), expectedLinks);

    try {
      const openSql = await apolloClient.call('QueryOpenVenueApiChanges', {});
      assert.ok(openSql.rows.some((r) => r.noticeId === e2eNoticeId), `Expected live SQL row for ${e2eNoticeId}`);
    } catch (err) {
      assert.equal(err.status, 503, `Unexpected QueryOpenVenueApiChanges error: ${err.message}`);
      assert.match(err.message, /DataFusion Query Kernel/i);
    }

    const impactBefore = await apolloClient.call('InspectVenueApiImpact', {
      venue: { type: 'ExecutionVenue', id: 'src:market:polymarket' },
    });
    assert.equal(impactBefore.approvalBlocked, true);
    assert.equal(impactBefore.blockingNoticeCount, 1);

    // Live polymorphic OpenOperationalReview on VenueApiChangeNotice + Machinery AdvanceOperationalReview!
    await apolloClient.apply('OpenOperationalReview', {
      reviewId: 'auto-review:venue-api-change:',
      target: { type: 'VenueApiChangeNotice', id: e2eNoticeId },
      reason: 'E2E Polymarket NEX empty hash requires adapter verification.',
      recommendations: 'Verify PR #1577 and #1578 before closing.',
    });
    const openedReviews = (await apolloClient.query({
      type: 'OperationalReview',
      where: { targetType: 'VenueApiChangeNotice', targetId: e2eNoticeId },
      limit: 10,
    })).items;
    assert.equal(openedReviews.length, 1);
    assert.equal(openedReviews[0].properties.triggerCategory, 'venue_api_change');
    assert.equal(openedReviews[0].properties.severity, 'high');

    // Fail-closed: closing as verified without remediationRef must reject with 409!
    await assert.rejects(
      apolloClient.apply('RecordVenueApiNoticeTriage', {
        notice: { type: 'VenueApiChangeNotice', id: e2eNoticeId },
        mitigationStatus: 'verified',
      }),
      (err) => err.status === 409,
    );

    // Succeeds with remediationRef, still blocked while OperationalReview is open!
    await apolloClient.apply('RecordVenueApiNoticeTriage', {
      notice: { type: 'VenueApiChangeNotice', id: e2eNoticeId },
      mitigationStatus: 'verified',
      remediationRef: 'proerror77/monday#1577',
      triageNotes: 'Adapted in PR #1577 and #1578.',
    });
    const impactStillReviewBlocked = await apolloClient.call('InspectVenueApiImpact', {
      venue: { type: 'ExecutionVenue', id: 'src:market:polymarket' },
    });
    assert.equal(impactStillReviewBlocked.approvalBlocked, true);

    // Fail-closed: OperationalReview cannot skip pending_review -> resolved directly
    await assert.rejects(
      apolloClient.apply('AdvanceOperationalReview', {
        review: openedReviews[0].ref,
        toStatus: 'resolved',
      }),
      (err) => err.status === 409,
      'AdvanceOperationalReview must reject pending_review -> resolved skip',
    );
    await apolloClient.apply('AdvanceOperationalReview', {
      review: openedReviews[0].ref,
      toStatus: 'investigating',
    });
    await apolloClient.apply('AdvanceOperationalReview', {
      review: openedReviews[0].ref,
      toStatus: 'resolved',
      recommendations: 'Verified PR #1577 and #1578.',
    });

    const impactAfter = await apolloClient.call('InspectVenueApiImpact', {
      venue: { type: 'ExecutionVenue', id: 'src:market:polymarket' },
    });
    assert.equal(impactAfter.approvalBlocked, false);
    assert.equal(impactAfter.blockingNoticeCount, 0);

    // Second sync with unchanged digest skips notice & preserves mitigationStatus=verified!
    const syncAgain = await syncVenueApiWatchToFoundry(apolloClient, {
      observedAt: '2026-12-18T08:15:00.000Z',
      surfaces: [],
      notices: [{
        noticeId: e2eNoticeId,
        title: 'Polymarket: Dec 18 Empty Order Book Hash',
        venueRef: 'src:market:polymarket',
        surfaceRef: e2eSurfaceId,
        externalNoticeId: 'pm-cl:2026-12-09:e2e-dec18',
        noticeKind: 'api_breaking',
        impactScope: 'prediction_clob',
        severity: 'breaking_live',
        mitigationStatus: 'open',
        publishedAt: '2026-12-09T00:00:00.000Z',
        detectedAt: '2026-12-18T08:15:00.000Z',
        effectiveAt: '2026-12-18T15:00:00.000Z',
        sourceUrl: 'https://docs.polymarket.com/changelog/predictions.md',
        evidenceDigest: SHA_CODE,
        sourceSystem: 'venue-api-watch:polymarket',
        summary: 'Empty hash on NEX snapshots requires sequence tracking.',
        affectedCrates: ['hft-data-adapter-polymarket', 'hft-execution-adapter-polymarket'],
        affectedServices: ['hft-live'],
      }],
    });
    assert.equal(syncAgain.noticesSkippedUnchanged, 1);
    assert.equal(syncAgain.noticesSubmitted, 0);

    // 7. Verify MondayV3 3.5.9 NBA Cross-Market Prediction Parity end-to-end inside the REAL Foundry engine
    //    (submit_stream_batch -> ingest_time_series -> RelateV3DomainRecords -> derived netEdgeBps & listedMarketCount
    //    -> ScanCrossVenuePredictionOpportunities + native Scenario counterfactual)!
    const { buildNbaCrossMarketV3Batches, canonicalJsonPyCompatible, sha256: sha256Nba } = await import('../../research-pipeline/paper_engine/nba_cross_market_to_v3.mjs');
    const nbaCapturedMs = Date.parse('2026-12-23T05:00:00.000Z');
    const nbaFrameBody = {
      captured_utc_ms: nbaCapturedMs,
      date_iso: '2026-12-23',
      prev_frame_sha256: '0'.repeat(64),
      spec_sha256: SHA_CODE,
      spec_version: 'monday.nba_cross_market.v1',
      games: [{
        date_iso: '2026-12-23',
        away_team: 'DET',
        home_team: 'ATL',
        poly_slug: 'nba-det-atl-2026-12-23',
        kalshi_event_ticker: 'KXNBAGAME-26DEC23DETATL',
        clock_window: 'pre_game_safe',
        rule_verdict: { passed: true, poly_includes_overtime: true, kalshi_aligned: true, postponement_clause_note: 'ok', block_reason: null },
        volume_24h_usd: 25000,
        away_out_count: 3,
        home_out_count: 0,
        away_report: {
          team: 'DET', token_id: '9001', poly_best_bid: 0.48, poly_best_ask: 0.49, poly_mid: 0.485,
          poly_top3_bid_usd: 4000, poly_top3_ask_usd: 5000, kalshi_mid: 0.41, sportsbook_prob: 0.405,
          bpi_prob: 0.42, fair_prob_l2: 0.42, taker_vwap_ask: 0.49, taker_v2_fee: 0.012495,
          net_taker_edge: -0.0825, maker_bid_quote: 0.48, net_maker_edge: -0.06,
          action: 'no_trade', recommended_usd: 0, reason: 'below_cost_matched_hurdle',
        },
        home_report: {
          team: 'ATL', token_id: '9002', poly_best_bid: 0.51, poly_best_ask: 0.52, poly_mid: 0.515,
          poly_top3_bid_usd: 5000, poly_top3_ask_usd: 4000, kalshi_mid: 0.59, sportsbook_prob: 0.595,
          bpi_prob: 0.58, fair_prob_l2: 0.583, taker_vwap_ask: 0.52, taker_v2_fee: 0.01248,
          net_taker_edge: 0.0505, maker_bid_quote: 0.51, net_maker_edge: 0.073,
          action: 'taker_shock_snipe', recommended_usd: 81, reason: 'net_taker_edge=+0.0505>=0.0180',
        },
      }],
    };
    const nbaBuilt = buildNbaCrossMarketV3Batches(
      {
        frameCount: 1,
        latestFrame: { ...nbaFrameBody, frame_sha256: sha256Nba(canonicalJsonPyCompatible(nbaFrameBody)) },
        ledger: { open_maker_quotes: {}, filled_positions: [], canceled_quotes: [] },
        codeDigest: SHA_CODE,
      },
      nbaCapturedMs + 5_000,
    );

    for (const [source, rows] of nbaBuilt.orderedBatches) {
      if (!rows.length) continue;
      const b = await apolloClient.service('submit_stream_batch', {
        source,
        stream: 'e2e-nba-v359',
        observedAt: nbaBuilt.observedIso,
        batchId: `e2e-nba-${source}`,
        mode: 'stream',
        rows,
      });
      for (let i = 0; i < 60; i += 1) {
        const st = await apolloClient.service('index_status', { id: b.id });
        if (st.state === 'applied' || st.state === 'failed') {
          assert.equal(st.state, 'applied', `Batch ${source} failed: ${JSON.stringify(st)}`);
          break;
        }
        await new Promise((r) => setTimeout(r, 200));
      }
    }
    for (const pt of nbaBuilt.timeSeriesPoints) {
      await apolloClient.service('ingest_time_series', {
        sync: pt.sync,
        ...(pt.datasource ? { datasource: pt.datasource } : {}),
        seriesId: pt.seriesId,
        points: [{ ts: pt.ts, value: pt.value }],
      });
    }
    for (const dom of ['Market', 'Opportunity', 'Strategy']) {
      await apolloClient.apply('RelateV3DomainRecords', { domain: dom });
    }

    // Verify real Foundry derived properties (`Instrument.listedMarketCount === 3` and `Opportunity.netEdgeBps`)!
    const atlInst = (await apolloClient.query({
      type: 'Instrument',
      where: { instrumentId: 'src:instrument:nba:2026-12-23:DET-ATL:ATL' },
      limit: 5,
    })).items[0];
    assert.equal(atlInst?.properties?.listedMarketCount, 3, '3 venues must converge onto venue-free ATL Instrument');

    const atlOpp = (await apolloClient.query({
      type: 'Opportunity',
      where: { opportunityId: 'src:opp:nba:2026-12-23:DET-ATL:ATL' },
      limit: 5,
    })).items[0];
    assert.ok(atlOpp && atlOpp.properties.netEdgeBps > 400, `Expected positive Foundry-derived netEdgeBps, got ${JSON.stringify(atlOpp?.properties)}`);
    assert.equal(atlOpp.properties.legCount, 2);

    const livePredScan = await apolloClient.call('ScanCrossVenuePredictionOpportunities', {
      asOf: nbaBuilt.observedIso,
      includeRejected: false,
    });
    assert.equal(livePredScan.actionableCount, 1);
    assert.equal(livePredScan.opportunities[0].outcomeId, 'ATL');
    assert.equal(livePredScan.opportunities[0].action, 'taker_shock_snipe');

    // Real standing pointer, indexed history and active-mandate alert recovery.
    const snapshot = new Map(nbaBuilt.orderedBatches).get('MarketRegimeSource')[0];
    const marketId = snapshot.properties.marketRef;
    const marketRef = { type: 'Market', id: marketId };
    const readMarket = async () => (await apolloClient.query({ type: 'Market', where: { marketId } })).items[0];
    assert.equal((await readMarket()).properties.lastRegimeRef, snapshot.key);
    const testMandateId = 'src:mandate:regime-alert';
    const testMandate = {
      title: 'Isolated regime alert', programRef: new Map(nbaBuilt.orderedBatches).get('PlaybookProgramSource')[0].key,
      portfolioRef: 'src:portfolio:test', riskPolicyRef: 'src:risk:test', targetMarketRefs: [marketId],
      state: 'ShadowProbing', environment: 'shadow', desiredState: 'active', observedState: 'active',
      allocatedCapital: { assetId: 'USDT', amount: '100' }, computeEndpointResourceId: 'test-endpoint',
      requestedBy: 'operator', configDigest: SHA_CODE,
    };
    const targetBatch = {
      domain: 'Strategy', objectTypes: ['TradingMandate'], objectIds: [testMandateId], relationNames: ['targetMarkets'],
    };
    await seedGovernanceFixture(apolloClient, 'TradingMandateSource', testMandateId, testMandate);
    await apolloClient.apply('RelateV3DomainRecords', targetBatch);
    const toxicRule = V3_AUTOMATE_RULES.find(r => r.name === 'ReviewToxicFlowRegime');
    const alerts = toxicRule.rule.query;
    const sets = buildV3OperationsSpec().savedObjectSets;
    const contagion = sets.find(s => s.name.includes('异常体制波及作战令')).expression;
    const risk = sets.find(s => s.name.includes('RiskBearing')).expression;
    const evaluate = async set => (await apolloClient.service('evaluate_set', { set })).items;
    for (const side of ['long', 'flat', undefined]) {
      const label = side ?? 'unclassified';
      await seedGovernanceFixture(apolloClient, 'PositionSource', 'src:position:alert:' + label, {
        title: 'Isolated ' + label + ' position', side, quantity: side === 'flat' ? '0' : '1', vwapPrice: '1',
        reconciliationStatus: 'reconciled', asOf: AT, nativeSource: 'account_ledger',
      });
    }
    const exposures = await evaluate(risk);
    assert.equal(exposures.some(item => item.ref.type === 'Opportunity'), false);
    assert.deepEqual(exposures.filter(item => item.ref.id.startsWith('src:position:alert:')).map(item => item.ref.id).sort(),
      ['src:position:alert:long', 'src:position:alert:unclassified']);
    for (const [index, regimeState] of ['toxic_flow_spike', 'normal'].entries()) {
      const id = 'src:regime:alert:' + index;
      const eventAt = new Date(nbaCapturedMs + 60_000).toISOString()
        .replace('.000Z', index === 0 ? '.000900Z' : '.000900001Z');
      await seedGovernanceFixture(apolloClient, 'MarketRegimeSource', id, {
        ...snapshot.properties, regimeState, eventAt, knownAt: eventAt,
      });
      const input = { domain: 'Market', objectTypes: ['MarketRegime'], objectIds: [id] };
      const requestId = randomUUID();
      const receipt = await apolloClient.apply('RelateV3DomainRecords', input, requestId);
      assert.equal(JSON.parse(receipt.id).linked, 1);
      assert.equal(JSON.parse(receipt.id).unlinked, 1);
      assert.deepEqual(await apolloClient.apply('RelateV3DomainRecords', input, requestId), receipt);
      assert.equal((await readMarket()).properties.lastRegimeRef, id);
      assert.deepEqual((await apolloClient.linked(marketRef, 'lastRegime', 'MarketRegime')).map(r => r.ref.id), [id]);
      const expected = index === 0 ? [testMandateId] : [];
      assert.deepEqual((await apolloClient.query(alerts)).items.map(r => r.ref.id), expected);
      assert.deepEqual((await evaluate(contagion)).map(r => r.ref.id), expected);
      if (index === 0) {
        const step = toxicRule.workflow.steps[0];
        const payload = Object.fromEntries(Object.entries(step.input).map(([key, arg]) =>
          [key, arg.object ? { type: 'TradingMandate', id: testMandateId } : arg.literal]));
        await apolloClient.apply(step.action, payload);
        await apolloClient.apply(step.action, payload);
        const reviews = await apolloClient.query({
          type: 'OperationalReview', where: { targetType: 'TradingMandate', targetId: testMandateId },
        });
        assert.equal(reviews.items.length, 1);

        const staleId = id + ':late';
        const staleAt = eventAt.replace('.000900Z', '.000100Z');
        await seedGovernanceFixture(apolloClient, 'MarketRegimeSource', staleId, {
          ...snapshot.properties, eventAt: staleAt, knownAt: staleAt, regimeState: 'normal',
        });
        assert.equal((await relateV3DomainRecords(apolloClient, { ...input, objectIds: [staleId] })).unlinked, 0);
        assert.equal((await readMarket()).properties.lastRegimeRef, id);

        // Later ingestion, earlier event on the same key. The source still
        // records the fact, but the accepted time and toxic state must survive.
        await seedGovernanceFixture(apolloClient, 'MarketRegimeSource', id, {
          ...snapshot.properties, regimeState: 'normal',
        }, '2026-12-17T08:00:00Z');
        assert.equal((await apolloClient.query({ type: 'MarketRegime', where: { regimeId: id } })).items[0].properties.regimeState, 'normal');
        await seedGovernanceFixture(apolloClient, 'MarketRegimeSource', 'src:regime:alert', {
          ...snapshot.properties, eventAt, knownAt: eventAt, regimeState: 'normal',
        });
        await relateV3DomainRecords(apolloClient, input);
        const accepted = (await readMarket()).properties;
        assert.equal(accepted.lastRegimeRef, id);
        assert.equal(accepted.lastRegimeEventAt, eventAt);
        assert.equal(accepted.lastRegimeState, 'toxic_flow_spike');
        assert.deepEqual((await evaluate(contagion)).map(r => r.ref.id), [testMandateId]);

        await seedGovernanceFixture(apolloClient, 'TradingMandateSource', testMandateId,
          { ...testMandate, targetMarketRefs: [] }, '2026-12-17T08:00:00Z');
        assert.equal((await relateV3DomainRecords(apolloClient, targetBatch)).unlinked, 1);
        assert.deepEqual((await apolloClient.query(alerts)).items, []);
        assert.deepEqual(await evaluate(contagion), []);
        await seedGovernanceFixture(apolloClient, 'TradingMandateSource', testMandateId, testMandate, '2026-12-18T08:00:00Z');
        assert.equal((await relateV3DomainRecords(apolloClient, targetBatch)).linked, 1);
        assert.deepEqual((await evaluate(contagion)).map(r => r.ref.id), [testMandateId]);
      }
    }
    const history = await apolloClient.query({ type: 'MarketRegime', where: { marketRef: marketId } });
    assert.equal(history.items.length, 5);
    const late = await relateV3DomainRecords(apolloClient, {
      domain: 'Market', objectTypes: ['MarketRegime'], objectIds: [snapshot.key],
    });
    assert.deepEqual([late.linked, late.unlinked], [0, 0]);
    assert.equal((await readMarket()).properties.lastRegimeRef, 'src:regime:alert:1');

    // Refresh an optional singleton on a separate source row. An omitted
    // reference must clear the edge, and a missing replacement is observable.
    const instrument = { type: 'Instrument', id: 'src:instrument:repair' };
    const underlyingRef = new Map(nbaBuilt.orderedBatches).get('UnderlyingSource')[0].key;
    const properties = { title: 'Relation fixture', productKind: 'spot', status: 'trading' };
    const select = { domain: 'Market', objectTypes: ['Instrument'], objectIds: [instrument.id], relationNames: ['underlying'] };
    await seedGovernanceFixture(apolloClient, 'InstrumentSource', instrument.id, { ...properties, underlyingRef });
    assert.equal((await relateV3DomainRecords(apolloClient, select)).linked, 1);
    assert.equal((await apolloClient.linked(instrument, 'underlying', 'Underlying'))[0].ref.id, underlyingRef);
    await seedGovernanceFixture(apolloClient, 'InstrumentSource', instrument.id, properties, '2026-12-17T08:00:00Z');
    assert.equal((await relateV3DomainRecords(apolloClient, select)).unlinked, 1);
    assert.deepEqual(await apolloClient.linked(instrument, 'underlying', 'Underlying'), []);
    await seedGovernanceFixture(apolloClient, 'InstrumentSource', instrument.id, {
      ...properties, underlyingRef: 'src:underlying:missing',
    }, '2026-12-18T08:00:00Z');
    const missing = await relateV3DomainRecords(apolloClient, { domain: 'Market', objectTypes: ['Instrument'] });
    assert.equal(missing.missingTargetsCount, 1);
    assert.deepEqual(missing.missingTargetsSample, ['InstrumentUnderlying']);

    // 8. Verify live field-level `edit_policy` (`propertyPolicies`) on real @mdn-foundry/engine@0.20.2 + PostgreSQL 17:
    //    `RecordOpportunityTriage` sets user_wins `triageNotes` + `executable: false`, while a subsequent stream batch
    //    with newer `observedAt` refreshes `latest_value` fields (`riskState`, `rejectionReason`, `costBreakdown`)!
    await apolloClient.apply('RecordOpportunityTriage', {
      opportunity: { type: 'Opportunity', id: 'src:opp:nba:2026-12-23:DET-ATL:ATL' },
      riskState: 'partial_cost_unverified',
      rejectionReason: 'stale_quote',
      triageNotes: 'E2E field-level edit_policy triage note must survive stream refresh',
    });
    const origOppRow = nbaBuilt.orderedBatches
      .find(([s]) => s === 'OpportunitySource')[1]
      .find((r) => r.key === 'src:opp:nba:2026-12-23:DET-ATL:ATL');
    const costAlerts = V3_AUTOMATE_RULES.find(r => r.name === 'ReviewPartialCostOpportunity').rule.query;
    for (const [label, patch] of Object.entries({
      candidate: {}, benchmark: { isBenchmark: true }, rejected: { riskState: 'rejected' },
      basis: { riskState: 'rule_basis_exposed' }, stale: { riskState: 'partial_cost_unverified', rejectionReason: 'stale_quote' },
    })) {
      await seedGovernanceFixture(apolloClient, 'OpportunitySource', 'src:cost-check:' + label, {
        ...origOppRow.properties, costCoverage: 'partial', executable: false, isBenchmark: false,
        costBreakdown: { ...origOppRow.properties.costBreakdown, coverage: 'partial' },
        riskState: 'partial_cost_unverified', rejectionReason: 'none', ...patch,
      });
    }
    const costMatches = (await apolloClient.query(costAlerts)).items.map(r => r.ref.id);
    assert.deepEqual(costMatches.filter(id => id.startsWith('src:cost-check:')).sort(), ['src:cost-check:basis', 'src:cost-check:candidate']);
    const refreshObservedIso = new Date(Date.now() + 5_000).toISOString();
    const refreshBatch = await apolloClient.service('submit_stream_batch', {
      source: 'OpportunitySource',
      stream: 'e2e-nba-v359',
      observedAt: refreshObservedIso,
      batchId: 'e2e-nba-OpportunitySource-refresh-2',
      mode: 'stream',
      rows: [{
        key: origOppRow.key,
        properties: {
          ...origOppRow.properties,
          riskState: 'bounded',
          rejectionReason: 'none',
          costBreakdown: {
            ...origOppRow.properties.costBreakdown,
            totalCostBps: 142.5,
          },
        },
      }],
    });
    for (let i = 0; i < 60; i += 1) {
      const st = await apolloClient.service('index_status', { id: refreshBatch.id });
      if (st.state === 'applied' || st.state === 'failed') {
        assert.equal(st.state, 'applied');
        break;
      }
      await new Promise((r) => setTimeout(r, 200));
    }
    const refreshedOpp = (await apolloClient.query({
      type: 'Opportunity',
      where: { opportunityId: 'src:opp:nba:2026-12-23:DET-ATL:ATL' },
      limit: 5,
    })).items[0];
    assert.equal(refreshedOpp.properties.executable, false, 'executable must remain user_wins=false');
    assert.equal(
      refreshedOpp.properties.triageNotes,
      'E2E field-level edit_policy triage note must survive stream refresh',
      'triageNotes must remain user_wins across stream refreshes',
    );
    assert.equal(refreshedOpp.properties.riskState, 'bounded', 'riskState must refresh via latest_value');
    assert.equal(refreshedOpp.properties.rejectionReason, 'none', 'rejectionReason must refresh via latest_value');
    assert.equal(refreshedOpp.properties.costBreakdown.totalCostBps, 142.5, 'costBreakdown must refresh via latest_value');
  } finally {
    try {
      psqlSuper('monday', `
        DELETE FROM eigos_monday.organization_members
        WHERE organization_id = 'monday-v3-apollo' AND member_owner <> '${operatorOwner}';
        WITH bumped AS (
          UPDATE eigos_monday.security_epoch
          SET epoch = nextval('eigos_monday.security_epoch_seq')
          WHERE singleton = true
          RETURNING epoch::text AS epoch
        )
        SELECT pg_notify('eigos_security_epoch', 'eigos_monday:' || epoch) FROM bumped;
      `);
    } catch {
      // Ignore cleanup errors if container already stopped.
    }
    rmSync(packDir, { recursive: true, force: true });
  }
});

test('MondayV3 P0 real-record research feedback closed loop (Funding Carry Tier-A R1/R2 + Strategy B + unlinked Paper rejection + restricted-input invariance + replay idempotency)', { timeout: 240_000 }, async () => {
  const { runIsolatedP0FeedbackLoopProof } = await import('../../research-pipeline/v3-rsi/p0-feedback-loop-driver.mjs');
  const researchToken = await env.token('research-agent');
  const evaluatorOwner = digest([ISSUER, TENANT, 'independent-evaluator']);
  const proof = await runIsolatedP0FeedbackLoopProof({
    baseUrl: env.base,
    operator,
    research,
    evaluator,
    researchToken,
    evaluatorOwner,
  });
  assert.equal(proof.ontology, 'MondayV3 3.10.0');
  assert.equal(proof.schema, 'monday.v3.p0_feedback_loop_proof.v2');
  // The P0 proof dates its synthetic observation five seconds ahead for ordering.
  const inspectR1 = () => research.call('InspectResearchDecision', { decisionId: proof.objectIds.decisionLogs.fundingR1 });
  let review = await inspectR1();
  for (let retry = 0; retry < 6 && review.reason === 'pit_observation:future_observedAt_after_as_of'; retry++) {
    await new Promise(resolve => setTimeout(resolve, 1000));
    review = await inspectR1();
  }
  assert.equal(review.recordedState, 'verified');
  assert.equal(review.currentVerified, true, review.reason);
  const reportUse = await research.call('InspectEvaluationReport', { reportId: proof.objectIds.evaluationReports.fundingR1InnerDevWinner });
  assert.equal(reportUse.kind, 'inner_dev');
  assert.equal(proof.historicalFacts.strategyBStatus.admittedRealResearchWins, 0);
  assert.equal(proof.newGovernedReplayConfig.preFixedUnguidedConfig.hypothesisAxis, 'cost_decision_rule');
  assert.equal(proof.unguidedBaselineComparison.unguided.hypothesisAxis, 'cost_decision_rule');
  assert.equal(proof.replayIdempotencyProof.axesBitForBitIdentical, true);
  assert.equal(proof.replayIdempotencyProof.recommendationBitForBitIdentical, true);
  assert.equal(proof.restrictedInputNegativeInvariance.researchAgentBitForBitZeroChange, true);
  assert.equal(proof.restrictedInputNegativeInvariance.privilegedOperatorBitForBitZeroChange, true);
  assert.equal(proof.guardRejections.unlinkedStrategyBPaperRecord.confirmActionStatus, 'rejected_409');
  assert.equal(proof.guardRejections.registerSplitMissingDatasetFamily, 'rejected_409');
  assert.equal(proof.guardRejections.registerSplitContradictoryDatasetFamily, 'rejected_409');
  assert.equal(proof.guardRejections.reportMissingSplitRefBorrow.confirmActionStatus, 'rejected_409');
  assert.equal(proof.guardRejections.observationMetricSpoofing.confirmActionStatus, 'rejected_409');
  assert.equal(proof.nextRoundExecutionInput.consumedFunction, 'RecommendNextResearchAxis');

  // P1-4 Live Docker E2E: run `restate_funding_v35_reports.mjs --apply` against throwaway Docker MondayV3,
  // preserving an immutable original v3.5 report verbatim while reading back all 8 `:restated-v36` companions!
  const { loadRestatementMap } = await import('../../research-pipeline/v3-rsi/restate_funding_v35_reports.mjs');
  const restateMap = loadRestatementMap();
  const sampleOrig = restateMap.reports[0];
  const seedOrigBatch = await operator.service('submit_stream_batch', {
    source: 'EvaluationReportSource',
    stream: 'e2e-v35-original-immutability-seed',
    observedAt: new Date().toISOString(),
    batchId: `e2e-v35-orig-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [{
      key: sampleOrig.originalReportId,
      properties: {
        reportId: sampleOrig.originalReportId,
        title: sampleOrig.original.title,
        studyRef: sampleOrig.studyRef,
        splitRef: sampleOrig.splitRef,
        protocolVersion: 'monday.eval.v3.5',
        evaluatorRole: 'independent-evaluator',
        metrics: sampleOrig.original.metrics,
        conclusion: 'meets_objectives',
        evidenceDigest: sampleOrig.original.evidenceDigest,
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    }],
  });
  for (let i = 0; i < 60; i += 1) {
    const st = await operator.service('index_status', { id: seedOrigBatch.id });
    if (st.state === 'applied') break;
    assert.notEqual(st.state, 'failed');
    await new Promise((r) => setTimeout(r, 150));
  }

  const opToken = await env.token('operator');
  const applyStdout = execFileSync(
    process.execPath,
    [
      'research-pipeline/v3-rsi/restate_funding_v35_reports.mjs',
      '--apply',
      '--foundry-url', env.base,
      '--token', opToken,
    ],
    { encoding: 'utf8' },
  );
  const applyParsed = JSON.parse(applyStdout);
  assert.equal(applyParsed.mode, 'applied-isolated');
  assert.equal(applyParsed.count, 8);
  assert.equal(applyParsed.indexStatus?.state, 'applied');

  // Verify original immutable v3.5 record is 100% untouched AND all 8 `:restated-v36` companions exist!
  const origAfter = (await operator.query({
    type: 'EvaluationReport',
    where: { reportId: sampleOrig.originalReportId },
    limit: 5,
  })).items[0];
  assert.ok(origAfter, 'Original v3.5 report must still exist');
  assert.equal(origAfter.properties.evidenceDigest, sampleOrig.original.evidenceDigest);
  assert.equal(origAfter.properties.metrics.grossReturnBps, sampleOrig.original.metrics.grossReturnBps);

  for (const entry of restateMap.reports) {
    const restatedDoc = (await operator.query({
      type: 'EvaluationReport',
      where: { reportId: entry.restatedReportId },
      limit: 5,
    })).items[0];
    assert.ok(restatedDoc, `Expected restated companion ${entry.restatedReportId} in isolated MondayV3`);
    assert.equal(restatedDoc.properties.restatesReportId, entry.originalReportId);
    assert.equal(restatedDoc.properties.metrics.grossAccountingBasis, 'pre_all_costs');
    assert.equal(restatedDoc.properties.costBreakdown.coverage, 'complete');
  }
});

// Run before the isolation suites tear down the shared Compose project.
test('MondayV3 offline CEX replay through real Actions and independent principals with a synthetic receipt', { timeout: 120_000 }, async () => {
  const f = syntheticReplay('binance_usdm');
  const second = syntheticReplay('binance_usdm', true);
  const inspect = (trial = f) => research.call('InspectCexReplay', { runId: trial.run.id });
  const runRow = async () => (await research.query({ type: 'ResearchRun', where: { runId: f.run.id } })).items[0];
  const advance = (client, toState) => client.apply('AdvanceStudyState', { study: f.study, toState });
  await evaluator.apply('RegisterProtectedWindowBoundary', f.boundary.actionInput);
  await research.apply('CreateStudy', { ...f.studyPayload, owner: 'research-agent' });
  await research.apply('RegisterValidationSplit', f.split);
  await assert.rejects(riskAgent.apply('RequestCexReplay', f.request), err => err.status === 403);
  await assert.rejects(research.apply('RequestCexReplay', f.request), err => err.status === 409);
  await advance(research, 'Planning');
  await advance(research, 'AwaitingPlanApproval');
  const created = (await research.query({ type: 'Study', where: { studyId: f.studyId } })).items[0].properties;
  assert.equal(created.owner, 'research-agent');
  assert.equal(created.createdByActor, digest([ISSUER, TENANT, 'research-agent']));
  await assert.rejects(advance(research, 'Executing'), err => err.status === 409);
  await advance(evaluator, 'Executing');
  await research.apply('RequestCexReplay', f.request);
  await research.apply('RequestCexReplay', second.request);
  assert.equal((await inspect()).status, 'pending');
  await assert.rejects(research.apply('RecordCexReplayResult', f.result), err => err.status === 409);
  await assert.rejects(research.apply('ApproveResearchRun', f.approval), err => err.status === 403);
  await operator.apply('ApproveResearchRun', f.approval);
  assert.equal((await inspect(second)).status, 'pending');
  await operator.apply('ApproveResearchRun', second.approval);
  await assert.rejects(research.apply('RecordCexReplayResult', {
    ...second.result, receiptJson: f.result.receiptJson,
  }), err => err.status === 409);
  await research.apply('RecordCexReplayResult', { ...second.result, receiptJson: JSON.stringify(second.failure) });
  assert.equal((await inspect(second)).status, 'failed');
  const ready = await inspect();
  assert.equal(ready.status, 'ready');
  assert.equal(ready.requestJson, f.request.requestJson);
  assert.equal(ready.requestSha256, f.result.requestSha256);
  const reviewId = 'gov:review:synthetic-cex-pickup';
  await evaluator.apply('OpenOperationalReview', {
    reviewId, target: f.study, priority: 'P0', reason: 'Check the replay input after approval.',
  });
  assert.equal((await inspect()).status, 'blocked');
  await assert.rejects(research.apply('RecordCexReplayResult', f.result), err => err.status === 409);
  await evaluator.apply('AdvanceOperationalReview', {
    review: { type: 'OperationalReview', id: reviewId }, toStatus: 'dismissed',
  });
  assert.deepEqual(await inspect(), ready);
  await research.apply('RecordCexReplayResult', f.result);
  const written = await runRow();
  assert.ok(written.properties.requestedBy && written.properties.approvedBy);
  assert.notEqual(written.properties.requestedBy, written.properties.approvedBy);
  await research.apply('RecordCexReplayResult', f.result);
  assert.equal((await runRow()).revision, written.revision);
  await assert.rejects(research.apply('RecordCexReplayResult', {
    ...f.result, receiptJson: JSON.stringify(f.failure),
  }), err => err.status === 409);
  assert.deepEqual(await inspect(), {
    ...ready, status: 'completed', receiptJson: f.result.receiptJson, receiptSha256: digestReplay(f.result.receiptJson),
  });
  const compare = await research.call('CompareResearchRuns', { studyId: f.studyId });
  assert.equal(compare.status, 'ok');
  assert.equal(compare.runs.length, 2);
  assert.equal(compare.runs.find(r => r.variable === 'baseline').realizedPnlUsd, f.receipt.realizedPnlUsd);
  assert.equal(compare.runs.find(r => r.variable === 'latencyMs').status, 'failed');
  // An ordinary finished diagnostic cannot be retrofitted into an independent replication.
  const binding = { run: second.run, directiveId: 'gov:dir:missing', replicationStudyId: f.studyId };
  await assert.rejects(research.apply('FreezeResearchReplication', binding), err => err.status === 409);
  const claim = { run: second.run, receiptDigest: digestReplay('receipt'), auditDigest: digestReplay('audit') };
  await assert.rejects(research.apply('AttestResearchReplication', claim), err => err.status === 403);
  await assert.rejects(evaluator.apply('AttestResearchReplication', claim), err => err.status === 409);
  for (const client of [research, evaluator]) {
    const review = await client.call('InspectResearchReplication', { runId: second.run.id });
    assert.equal(review.adopted, false);
    assert.equal(review.feedbackEligible, false);
    assert.equal(review.verdict, 'inconclusive');
  }
});

test('MondayV3 freezes the two-period synthetic comparison before per-run approval', { timeout: 120_000 }, async () => {
  const trials = [4, 7].flatMap(day => [false, true].map(change => syntheticReplay('bybit_linear', change, day)));
  const [first, guided, later] = trials;
  const directiveId = 'gov:dir:synthetic-replication';
  await evaluator.apply('RegisterProtectedWindowBoundary', first.boundary.actionInput);
  await research.apply('CreateLearningDirective', {
    directiveId, scope: first.studyPayload.datasetFamily, title: 'Synthetic latency test',
    summary: 'Compare two fixed latency values.', falsifiedClaim: 'Latency is immaterial.',
    recordedAt: '2026-05-01T00:00:00.000Z', recordedBy: 'synthetic-author',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
  });
  for (const trial of [first, later]) {
    await research.apply('CreateStudy', {
      ...trial.studyPayload, addressedDirectiveRefs: [directiveId], knownAt: new Date().toISOString(),
      targetMetric: 'paired_net_lift_usd', targetThreshold: 0,
      budgetCapJson: '{"maxTrials":2,"replication":"synthetic"}',
      ...(trial === later ? { parentStudyRef: first.studyId } : {}),
    });
    await research.apply('RegisterValidationSplit', { ...trial.split, knownAt: new Date().toISOString() });
    for (const toState of ['Planning', 'AwaitingPlanApproval', 'Executing']) {
      await (toState === 'Executing' ? evaluator : research).apply('AdvanceStudyState', { study: trial.study, toState });
    }
  }
  for (const t of trials) await research.apply('RequestCexReplay', t.request);
  await assert.rejects(operator.apply('ApproveResearchRun', first.approval), err => err.status === 409);
  await research.apply('FreezeResearchReplication', { run: guided.run, directiveId, replicationStudyId: later.studyId });
  for (const t of trials) {
    await operator.apply('ApproveResearchRun', t.approval);
    await research.apply('RecordCexReplayResult', t.result);
  }
  const result = await evaluator.call('InspectResearchReplication', { runId: guided.run.id });
  assert.equal(result.adopted, true);
  assert.equal(result.consumed, true);
  assert.equal(result.reason, 'synthetic_only');
  assert.equal(result.verdict, 'inconclusive');
  assert.equal(result.feedbackEligible, false);
});

test('MondayV3 reserves two future periods via live role checks and refuses early evidence', { timeout: 120_000 }, async () => {
  // Real engine time. No permit, tape, worker or result is created in this test.
  const f = forwardFixture();
  const lookup = async (type, where) => (await research.query({ type, where })).items;
  await evaluator.apply('RegisterProtectedWindowBoundary', {
    ...f.boundary.actionInput, boundaryId: 'gov:boundary:prospective-latency',
  });
  await research.apply('CreateLearningDirective', f.directive);
  const [lesson] = await lookup('LearningDirective', { directiveId: f.directive.directiveId });
  assert.ok(lesson.properties.registeredBy && lesson.properties.registeredAt);
  assert.notEqual(lesson.properties.registeredBy, f.directive.recordedBy);
  for (const s of f.studies) {
    const study = { type: 'Study', id: s.studyId };
    await assert.rejects(research.apply('CreateStudy', { ...s, knownAt: f.directive.recordedAt }), err => err.status === 409);
    await research.apply('CreateStudy', s);
    for (const toState of ['Planning', 'AwaitingPlanApproval']) {
      await research.apply('AdvanceStudyState', { study, toState });
    }
    const approve = { study, toState: 'Executing' };
    await assert.rejects(research.apply('AdvanceStudyState', approve), err => err.status === 409);
    await evaluator.apply('AdvanceStudyState', approve);
  }
  await assert.rejects(evaluator.apply('PrecommitForwardReplication', f.precommit), err => err.status === 403);
  await research.apply('PrecommitForwardReplication', f.precommit);
  await assert.rejects(research.apply('PrecommitForwardReplication', f.precommit), err => err.status === 409);
  const [first, later] = await Promise.all(f.studies.map(async ({ studyId }) => (await lookup('Study', { studyId }))[0].properties));
  assert.match(first.forwardDigest, /^[a-f0-9]{64}$/);
  assert.equal(first.forwardDigest, later.forwardDigest);
  assert.equal(first.forwardCommittedAt, later.forwardCommittedAt);
  assert.equal(first.forwardCommittedBy, lesson.properties.registeredBy);
  assert.notEqual(first.forwardCommittedBy, first.forwardPlanApprover);
  assert.ok(Date.parse(first.forwardCommittedAt) < Date.parse(first.periodFrom));
  assert.deepEqual(JSON.parse(later.forwardPlanJson), f.precommit);
  for (const split of f.splits) {
    await assert.rejects(research.apply('RegisterValidationSplit', split), err => err.status === 409);
    await assert.rejects(evaluator.apply('RegisterValidationSplit', split), err => err.status === 409);
    assert.deepEqual(await lookup('ValidationSplit', { splitId: split.splitId }), []);
  }
  for (const { request } of f.requests) {
    await assert.rejects(research.apply('RequestCexReplay', request), err => err.status === 409);
  }
  for (const { studyId } of f.studies) assert.deepEqual(await lookup('ResearchRun', { studyRef: studyId }), []);
  // Exercise the action ACL on an existing, historical run. It can never be reviewed as forward.
  const review = { ...f.review, run: syntheticReplay('binance_usdm').run, replicationDigest: first.forwardDigest };
  await assert.rejects(research.apply('VerifyForwardReplicationInputs', review), err => err.status === 403);
  await assert.rejects(evaluator.apply('VerifyForwardReplicationInputs', review), err => err.status === 409);
});

test('MondayV3 PR #148 Codex E2E: High-privilege unmarked writes with synthetic marked rows (T1) & fresh NBA static/dynamic CreateStudy (T5)', { timeout: 180_000 }, async () => {
  const { NBA_V3_STUDIES, buildOagPayloadsFromBacktestReport } = await import('../../research-pipeline/paper_engine/nba_oag_research_sync.mjs');
  const { buildProtectedWindowBoundaryPayload } = await import('../../research-pipeline/v3-rsi/protected-window-boundary.mjs');

  const nowIso = new Date().toISOString();
  // Publish authoritative non-sensitive dynamic boundary projection for monday.synthetic_mac_t1.v1
  const t1Boundary = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:e2e-t1-mac',
    datasetFamily: 'monday.synthetic_mac_t1.v1',
    boundaryAuthorityProducer: 'independent-evaluator',
    protectedWindows: [
      { windowId: 'src:split:e2e-t1-synthetic-sealed', role: 'sealed_holdout', rangeFrom: '2026-12-22T02:28:47.439Z', rangeTo: '2026-12-23T06:28:47.439Z', purgeGapSeconds: 28800 },
      { windowId: 'src:split:e2e-t1-synthetic-fold', role: 'validation', rangeFrom: '2026-09-30T00:00:00.000Z', rangeTo: '2026-10-31T00:00:00.000Z', purgeGapSeconds: 28800 },
    ],
    restrictedRefIds: [
      'src:split:e2e-t1-synthetic-sealed',
      'src:split:e2e-t1-synthetic-fold',
      'src:eval:e2e-t1-synthetic-sealed',
      'src:eval:e2e-t1-synthetic-fold',
    ],
  });
  await evaluator.apply('RegisterProtectedWindowBoundary', t1Boundary.actionInput);
  const waitApplied = async (batchId) => {
    for (let i = 0; i < 60; i += 1) {
      const st = await operator.service('index_status', { id: batchId });
      if (st.state === 'applied') return;
      assert.notEqual(st.state, 'failed', `Stream batch failed: ${JSON.stringify(st)}`);
      await new Promise((r) => setTimeout(r, 150));
    }
    throw new Error(`Timed out waiting for batch ${batchId}`);
  };

  // 1. Thread 1 Live Docker Proof: seed synthetic SEALED_HOLDOUT + FOLD_VALIDATION EvaluationReport & ValidationSplit rows!
  const markSplitsBatch = await operator.service('submit_stream_batch', {
    source: 'ValidationSplitSource',
    stream: 'e2e-codex-t1-marked-splits',
    observedAt: nowIso,
    batchId: `e2e-t1-splits-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [
      {
        key: 'src:split:e2e-t1-synthetic-sealed',
        properties: {
          splitId: 'src:split:e2e-t1-synthetic-sealed',
          title: 'Synthetic SEALED_HOLDOUT Split for MAC Taint Proof',
          studyRef: 'gov:study:p0-funding-r1-unsealed',
          datasetFamily: 'monday.synthetic_mac_t1.v1',
          role: 'sealed_holdout',
          frozen: true,
          rangeFrom: '2026-12-22T02:28:47.439Z',
          rangeTo: '2026-12-23T06:28:47.439Z',
          dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
          markings: ['SEALED_HOLDOUT'],
        },
      },
      {
        key: 'src:split:e2e-t1-synthetic-fold',
        properties: {
          splitId: 'src:split:e2e-t1-synthetic-fold',
          title: 'Synthetic FOLD_VALIDATION Split for MAC Taint Proof',
          studyRef: 'gov:study:p0-funding-r1-unsealed',
          datasetFamily: 'monday.synthetic_mac_t1.v1',
          role: 'validation',
          frozen: true,
          rangeFrom: '2026-09-30T00:00:00.000Z',
          rangeTo: '2026-10-31T00:00:00.000Z',
          dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
          markings: ['FOLD_VALIDATION'],
        },
      },
    ],
  });
  await waitApplied(markSplitsBatch.id);

  const markEvalsBatch = await operator.service('submit_stream_batch', {
    source: 'EvaluationReportSource',
    stream: 'e2e-codex-t1-marked-evals',
    observedAt: nowIso,
    batchId: `e2e-t1-evals-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [
      {
        key: 'src:eval:e2e-t1-synthetic-sealed',
        properties: {
          reportId: 'src:eval:e2e-t1-synthetic-sealed',
          title: 'Synthetic SEALED_HOLDOUT Report for MAC Taint Proof',
          studyRef: 'gov:study:p0-funding-r1-unsealed',
          splitRef: 'src:split:e2e-t1-synthetic-sealed',
          protocolVersion: 'monday.eval.v3.6',
          evaluatorRole: 'independent-evaluator',
          conclusion: 'meets_objectives',
          metrics: { tradeCount: 10, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 20, netReturnBps: 10, meanNetBps: 10, realizedSlippageBps: 2, maxDrawdownPct: 1.0 },
          costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
          evidenceDigest: 'f'.repeat(64),
          dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
          markings: ['SEALED_HOLDOUT'],
        },
      },
      {
        key: 'src:eval:e2e-t1-synthetic-fold',
        properties: {
          reportId: 'src:eval:e2e-t1-synthetic-fold',
          title: 'Synthetic FOLD_VALIDATION Report for MAC Taint Proof',
          studyRef: 'gov:study:p0-funding-r1-unsealed',
          splitRef: 'src:split:e2e-t1-synthetic-fold',
          protocolVersion: 'monday.eval.v3.6',
          evaluatorRole: 'independent-evaluator',
          conclusion: 'meets_objectives',
          metrics: { tradeCount: 10, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 20, netReturnBps: 10, meanNetBps: 10, realizedSlippageBps: 2, maxDrawdownPct: 1.0 },
          costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
          evidenceDigest: 'e'.repeat(64),
          dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
          markings: ['FOLD_VALIDATION'],
        },
      },
    ],
  });
  await waitApplied(markEvalsBatch.id);

  // Confirm privileged operator CAN actually read those synthetic marked rows (proving the MAC precondition!)
  const opVisibleSealed = (await operator.query({ type: 'EvaluationReport', where: { reportId: 'src:eval:e2e-t1-synthetic-sealed' }, limit: 5 })).items;
  assert.equal(opVisibleSealed.length, 1, 'Operator must be cleared to see synthetic SEALED_HOLDOUT row');
  for (const client of [research, operator]) {
    const masked = await client.call('InspectEvaluationReport', { reportId: 'src:eval:e2e-t1-synthetic-sealed' });
    assert.deepEqual(masked, { status: 'unavailable', kind: 'unclassified', reason: 'not_available', feedbackEligible: false });
  }

  // Now run clean unmarked writes as BOTH privileged `operator` AND `independent-evaluator` -> ALL MUST SUCCEED with ZERO MAC taint!
  await operator.apply('CreateLearningDirective', {
    directiveId: 'gov:dir:e2e-t1-op-clean',
    title: 'Operator Clean Unmarked Directive',
    scope: 'cross_arb_carry',
    summary: 'Clean directive created by privileged operator on unsealed inner_dev while marked rows exist in store.',
    falsifiedClaim: 'Unrelated restricted rows block clean directives.',
    recordedAt: nowIso,
    recordedBy: 'operator',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });
  await evaluator.apply('CreateLearningDirective', {
    directiveId: 'gov:dir:e2e-t1-eval-clean',
    title: 'Evaluator Clean Unmarked Directive',
    scope: 'cross_arb_carry',
    summary: 'Clean directive created by independent-evaluator on unsealed inner_dev while marked rows exist in store.',
    falsifiedClaim: 'Unrelated restricted rows block clean directives.',
    recordedAt: nowIso,
    recordedBy: 'independent-evaluator',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });

  // Research creates the Study, the evaluator supplies the split and the operator approves without MAC taint.
  await research.apply('CreateStudy', {
    studyId: 'gov:study:e2e-t1-mac-clean',
    title: 'MAC-Clean Unmarked Study Alongside Synthetic Marked Rows',
    owner: 'research-agent',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'horizon',
    researchAllocationMode: 'manual',
    datasetFamily: 'monday.synthetic_mac_t1.v1',
    problem: 'Prove unmarked RegisterValidationSplit and AdvanceStudyState succeed for privileged actors without MAC taint.',
    targetMetric: 'meanNetBps',
    targetThreshold: 5.0,
    periodFrom: '2026-06-01T00:00:00.000Z',
    periodTo: '2026-06-20T00:00:00.000Z',
  });
  await evaluator.apply('RegisterValidationSplit', {
    splitId: 'gov:split:e2e-t1-mac-clean-dev',
    title: 'Evaluator Registered Clean Inner-Dev Split',
    studyRef: 'gov:study:e2e-t1-mac-clean',
    datasetFamily: 'monday.synthetic_mac_t1.v1',
    role: 'inner_dev',
    frozen: true,
    rangeFrom: '2026-06-01T00:00:00.000Z',
    rangeTo: '2026-06-15T00:00:00.000Z',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });
  await operator.apply('AdvanceStudyState', { study: { type: 'Study', id: 'gov:study:e2e-t1-mac-clean' }, toState: 'Planning' });
  await operator.apply('AdvanceStudyState', { study: { type: 'Study', id: 'gov:study:e2e-t1-mac-clean' }, toState: 'AwaitingPlanApproval' });
  const executeClean = { study: { type: 'Study', id: 'gov:study:e2e-t1-mac-clean' }, toState: 'Executing' };
  await assert.rejects(research.apply('AdvanceStudyState', executeClean), err => err.status === 409);
  await operator.apply('AdvanceStudyState', executeClean);
  const t1StudyAfter = (await operator.query({ type: 'Study', where: { studyId: 'gov:study:e2e-t1-mac-clean' }, limit: 5 })).items[0];
  assert.equal(t1StudyAfter.properties.state, 'Executing');

  // Overlapping split against historical FOLD_VALIDATION/sealed window STILL rejects 409 without reading marked rows!
  await assert.rejects(
    evaluator.apply('RegisterValidationSplit', {
      splitId: 'gov:split:e2e-t1-overlap-bad',
      title: 'Overlapping Split Must Still Fail 409',
      studyRef: 'gov:study:e2e-t1-mac-clean',
      datasetFamily: 'monday.synthetic_mac_t1.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-09T00:00:00.000Z',
      rangeTo: '2026-12-12T00:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }),
    (err) => err.status === 409,
  );

  // Privileged `operator` registers an unmarked PlaybookProgram while marked rows exist -> HTTP 200, ZERO MAC taint!
  const allEligDirs = (await operator.call('ListEligibleResearchDirectives', {})).eligibleDirectives.map((d) => d.directiveId).sort();
  await operator.apply('RegisterPlaybookProgram', {
    programId: 'gov:prog:e2e-t1-op-clean',
    title: 'Operator Clean Unmarked Program Alongside Synthetic Sealed Rows',
    archetype: 'SynchronizedMultiLeg',
    paradigm: 'cross_arb_carry',
    strategyFamily: 'synthetic_mac_t1_family',
    isBaselineAnchor: true,
    objective: 'Prove unmarked RegisterPlaybookProgram succeeds for privileged operator alongside marked rows.',
    codeDigest: SHA_CODE,
    legFailurePolicy: 'passive_flatten',
    studyRef: 'gov:study:e2e-t1-mac-clean',
    addressedDirectiveRefs: allEligDirs,
  });

  // Privileged `independent-evaluator` verifies a clean research DecisionLog via ConfirmTradingDecisionOutcome while marked rows exist -> HTTP 200, ZERO MAC taint!
  const t1EvalBatch = await operator.service('submit_stream_batch', {
    source: 'EvaluationReportSource',
    stream: 'e2e-codex-t1-clean-eval',
    observedAt: nowIso,
    batchId: `e2e-t1-clean-eval-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [{
      key: 'src:eval:e2e-t1-mac-clean',
      properties: {
        reportId: 'src:eval:e2e-t1-mac-clean',
        title: 'Clean Inner-Dev Report for MAC Taint Proof',
        studyRef: 'gov:study:e2e-t1-mac-clean',
        splitRef: 'gov:split:e2e-t1-mac-clean-dev',
        programRef: 'gov:prog:e2e-t1-op-clean',
        protocolVersion: 'monday.eval.v3.6',
        evaluatorRole: 'independent-evaluator',
        conclusion: 'meets_objectives',
        metrics: { tradeCount: 20, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 30, netReturnBps: 20, meanNetBps: 20, realizedSlippageBps: 2, maxDrawdownPct: 1.0 },
        costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
        evidenceDigest: 'b'.repeat(64),
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    }],
  });
  await waitApplied(t1EvalBatch.id);

  const researchToken = await env.token('research-agent');
  const evaluatorOwner = digest([ISSUER, TENANT, 'independent-evaluator']);
  const createScenResp = await fetch(`${env.base}/ontology/scenarios`, {
    method: 'POST',
    headers: { authorization: `Bearer ${researchToken}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      requestId: randomUUID(),
      name: 'E2E T1/T4 Program-Only Research Decision Alongside Marked Rows',
      description: 'Verify MatchResearchDecision resolves parent Study from PlaybookProgram-only Scenario and ConfirmTradingDecisionOutcome succeeds with ZERO MAC taint.',
      organizationId: 'monday',
      ontology: 'MondayV3',
    }),
  });
  if (!createScenResp.ok) throw new Error(`POST /ontology/scenarios failed: ${await createScenResp.text()}`);
  const t1Scenario = await createScenResp.json();
  // Stage ONLY a PlaybookProgram challenger inside the Scenario (Study is NOT modified in Scenario -> live Thread 4 proof!)
  const scenProgRes = await fetch(`${env.base}/ontology/actions`, {
    method: 'POST',
    headers: { authorization: `Bearer ${researchToken}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      action: 'RegisterPlaybookProgram',
      input: {
        programId: 'gov:prog:e2e-t1-scen-challenger',
        title: 'Program-Only Scenario Challenger (Resolves Parent Study)',
        archetype: 'SynchronizedMultiLeg',
        paradigm: 'cross_arb_carry',
        strategyFamily: 'synthetic_mac_t1_family',
        baselineProgramRef: 'gov:prog:e2e-t1-op-clean',
        objective: 'Live Thread 4 proof: MatchResearchDecision resolves studyRef from PlaybookProgram-only Scenario.',
        codeDigest: SHA_CODE,
        legFailurePolicy: 'passive_flatten',
        studyRef: 'gov:study:e2e-t1-mac-clean',
        addressedDirectiveRefs: allEligDirs,
      },
      requestId: randomUUID(),
      organization: 'monday',
      ontology: 'MondayV3',
      scenarioId: t1Scenario.id,
    }),
  });
  if (!scenProgRes.ok) throw new Error(`Scenario RegisterPlaybookProgram failed: ${await scenProgRes.text()}`);
  const scenRows = (await research.query({ type: 'OntologyScenario', where: { id: t1Scenario.id }, limit: 5 })).items;
  const scenRev = scenRows[0]?.properties?.revision ?? (t1Scenario.revision + 1);
  await research.apply('SubmitScenarioReview', {
    id: t1Scenario.id,
    revision: scenRev,
    reviewers: [evaluatorOwner],
  });
  const t1Review = await evaluator.service('inspect_scenario_review', { id: t1Scenario.id });
  await evaluator.apply('ApproveScenarioReview', {
    id: t1Scenario.id,
    revision: t1Review.revision,
    snapshot: t1Review.snapshot,
    decision: {
      reason: 'Confirm Program-only Scenario resolves studyRef and ConfirmTradingDecisionOutcome succeeds with ZERO MAC taint.',
      alternative: 'Skip verification.',
      rejectedBecause: 'Required for P0 closed loop.',
      expectedMetrics: { minMeanNetBps: 5.0, maxDrawdownPct: 5.0 },
    },
  });
  const t1Decs = (await evaluator.query({
    type: 'DecisionLog',
    where: { studyRef: 'gov:study:e2e-t1-mac-clean' },
    limit: 10,
  })).items;
  const t1Dec = t1Decs.find((d) => d.properties?.scenarioId === t1Scenario.id);
  assert.ok(t1Dec, 'Expected ResearchDecisionLoop to capture DecisionLog with resolved studyRef from Program-only Scenario');
  assert.equal(t1Dec.properties.studyRef, 'gov:study:e2e-t1-mac-clean');

  const t1ObsBatch = await operator.service('submit_stream_batch', {
    source: 'DecisionObservationSource',
    stream: 'e2e-codex-t1-clean-obs',
    observedAt: nowIso,
    batchId: `e2e-t1-clean-obs-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [{
      key: 'src:obs:e2e-t1-mac-clean',
      properties: {
        id: 'src:obs:e2e-t1-mac-clean',
        title: 'Clean Research Observation for MAC Taint Proof',
        decisionId: t1Dec.ref.id,
        observationDomain: 'research_evaluation',
        studyRef: 'gov:study:e2e-t1-mac-clean',
        evaluationReportRef: 'src:eval:e2e-t1-mac-clean',
        splitRef: 'gov:split:e2e-t1-mac-clean-dev',
        observedAt: new Date(Date.now() + 2000).toISOString(),
        evidence: 'synthetic',
        metrics: { meanNetBps: 20, maxDrawdownPct: 1.0, tradeCount: 20 },
      },
    }],
  });
  await waitApplied(t1ObsBatch.id);

  await evaluator.apply('ConfirmTradingDecisionOutcome', {
    decision: { type: 'DecisionLog', id: t1Dec.ref.id },
    revision: t1Dec.revision,
    observation: { type: 'DecisionObservation', id: 'src:obs:e2e-t1-mac-clean' },
    assessment: 'supported',
    lesson: 'Clean inner_dev observation verified by privileged evaluator with ZERO MAC taint alongside synthetic marked rows.',
    appliesWhen: 'cross_arb_carry synthetic_mac_t1',
  });
  const t1DecVerified = (await evaluator.query({ type: 'DecisionLog', where: { id: t1Dec.ref.id }, limit: 5 })).items[0];
  assert.equal(t1DecVerified.properties.state, 'verified');

  // 2. Thread 5 Live Docker Proof: Fresh static NBA_V3_STUDIES + dynamic buildOagPayloadsFromBacktestReport CreateStudy -> HTTP 200!
  const freshStaticNba = NBA_V3_STUDIES[0];
  await research.apply('CreateStudy', freshStaticNba);
  const staticReadback = (await research.query({ type: 'Study', where: { studyId: freshStaticNba.studyId }, limit: 5 })).items[0];
  assert.ok(staticReadback, 'Static NBA_V3_STUDIES[0] must be created via CreateStudy');
  assert.equal(staticReadback.properties.paradigm, 'prediction_parity');
  assert.equal(staticReadback.properties.hypothesisAxis, 'cost_decision_rule');
  assert.equal(staticReadback.properties.researchAllocationMode, 'manual');

  const dynNbaBuilt = buildOagPayloadsFromBacktestReport({
    schema_version: 'monday.nba_e2e_halftime_stern.v1',
    total_games: 88,
    date_range: ['2026-11-01', '2026-12-20'],
    falsified: true,
    falsified_claim: 'Halftime pure-score Stern beats real top-of-book ask cost.',
  });
  await research.apply('CreateStudy', dynNbaBuilt.studyPayload);
  const dynReadback = (await research.query({ type: 'Study', where: { studyId: dynNbaBuilt.studyPayload.studyId }, limit: 5 })).items[0];
  assert.ok(dynReadback, 'Dynamic buildOagPayloadsFromBacktestReport study must be created via CreateStudy');
  assert.equal(dynReadback.properties.paradigm, 'prediction_parity');
  assert.equal(dynReadback.properties.hypothesisAxis, 'calibration');
  assert.equal(dynReadback.properties.researchAllocationMode, 'manual');
});

test('MondayV3 PR #148 Final Blocker Live Docker E2E: Dynamic Protected-Window Boundary Projection 6-Dimension Matrix (operator & research-agent)', { timeout: 240_000 }, async () => {
  const { buildProtectedWindowBoundaryPayload } = await import('../../research-pipeline/v3-rsi/protected-window-boundary.mjs');

  const nowMs = Date.now();
  const nowIso = new Date(nowMs).toISOString();
  const genIso = new Date(nowMs - 60_000).toISOString();
  const expIso = new Date(nowMs + 30 * 86_400_000).toISOString();
  const waitApplied = async (batchId) => {
    for (let i = 0; i < 60; i += 1) {
      const st = await operator.service('index_status', { id: batchId });
      if (st.state === 'applied') return;
      assert.notEqual(st.state, 'failed', `Stream batch failed: ${JSON.stringify(st)}`);
      await new Promise((r) => setTimeout(r, 150));
    }
    throw new Error(`Timed out waiting for batch ${batchId}`);
  };

  // Future synthetic window completely OUTSIDE the 14-entry static historical list
  const FUTURE_FAMILY = 'monday.synthetic_future_corpus.v1';
  const FUTURE_SEALED_ID = 'src:split:e2e-future-20261228-sealed';
  const FUTURE_FOLD_ID = 'src:split:e2e-future-20261226-fold';
  const FUTURE_OPAQUE_EVAL_ID = 'src:eval:e2e-future-corpus-opaque-99';

  // Seed synthetic future SEALED_HOLDOUT + FOLD_VALIDATION splits & opaque sealed EvaluationReport
  const futureStudyId = 'gov:study:e2e-future-clean';
  await research.apply('CreateStudy', {
    studyId: futureStudyId,
    title: 'E2E Future Dynamic Boundary Study',
    owner: 'research-agent',
    paradigm: 'onchain_mev',
    hypothesisAxis: 'horizon',
    researchAllocationMode: 'bandit_guided',
    datasetFamily: FUTURE_FAMILY,
    problem: 'Verify dynamic boundary projection across all 6 dimensions in live Docker MondayV3.',
    targetMetric: 'meanNetBps',
    targetThreshold: 5.0,
    periodFrom: '2026-12-23T00:00:00.000Z',
    periodTo: '2026-12-25T12:00:00.000Z',
    knownAt: nowIso,
  });

  const seedFutureMarkedSplits = await operator.service('submit_stream_batch', {
    source: 'ValidationSplitSource',
    stream: 'e2e-future-marked-splits',
    observedAt: nowIso,
    batchId: `e2e-future-marked-splits-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [
      {
        key: FUTURE_SEALED_ID,
        properties: {
          splitId: FUTURE_SEALED_ID,
          title: 'Future Synthetic SEALED_HOLDOUT Window (2026-12-28..30)',
          studyRef: futureStudyId,
          datasetFamily: FUTURE_FAMILY,
          role: 'sealed_holdout',
          frozen: true,
          rangeFrom: '2026-12-28T00:00:00.000Z',
          rangeTo: '2026-12-30T00:00:00.000Z',
          dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
          markings: ['SEALED_HOLDOUT'],
        },
      },
      {
        key: FUTURE_FOLD_ID,
        properties: {
          splitId: FUTURE_FOLD_ID,
          title: 'Future Synthetic FOLD_VALIDATION Window (2026-12-26..27)',
          studyRef: futureStudyId,
          datasetFamily: FUTURE_FAMILY,
          role: 'validation',
          frozen: true,
          rangeFrom: '2026-12-26T00:00:00.000Z',
          rangeTo: '2026-12-27T00:00:00.000Z',
          dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
          markings: ['FOLD_VALIDATION'],
        },
      },
    ],
  });
  await waitApplied(seedFutureMarkedSplits.id);

  const seedFutureMarkedEval = await operator.service('submit_stream_batch', {
    source: 'EvaluationReportSource',
    stream: 'e2e-future-marked-eval',
    observedAt: nowIso,
    batchId: `e2e-future-marked-eval-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [{
      key: FUTURE_OPAQUE_EVAL_ID,
      properties: {
        reportId: FUTURE_OPAQUE_EVAL_ID,
        title: 'Future Synthetic Sealed Report (Opaque ID)',
        studyRef: futureStudyId,
        splitRef: FUTURE_SEALED_ID,
        protocolVersion: 'monday.eval.v3.6',
        evaluatorRole: 'independent-evaluator',
        conclusion: 'meets_objectives',
        metrics: { tradeCount: 30, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 75, netReturnBps: 65, meanNetBps: 65, realizedSlippageBps: 2, maxDrawdownPct: 0.4 },
        costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
        evidenceDigest: 'c'.repeat(64),
        dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
        markings: ['SEALED_HOLDOUT'],
      },
    }],
  });
  await waitApplied(seedFutureMarkedEval.id);

  // Dimension 4a (BEFORE publishing boundary projection): MISSING projection MUST FAIL CLOSED (409) for BOTH operator AND research-agent!
  for (const [label, client] of [['operator', operator], ['research-agent', research]]) {
    await assert.rejects(
      client.apply('RegisterValidationSplit', {
        splitId: `gov:split:e2e-missing-proj-${label}`,
        title: 'Must Fail Without Boundary Projection',
        studyRef: futureStudyId,
        datasetFamily: FUTURE_FAMILY,
        role: 'train',
        frozen: true,
        rangeFrom: '2026-12-20T00:00:00.000Z',
        rangeTo: '2026-12-22T00:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      }),
      (err) => err.status === 409,
      `Dim 4a (${label}): RegisterValidationSplit must fail closed (409) when boundary projection is missing`,
    );
  }
  await research.apply('AdvanceStudyState', { study: { type: 'Study', id: futureStudyId }, toState: 'Planning' });
  await research.apply('AdvanceStudyState', { study: { type: 'Study', id: futureStudyId }, toState: 'AwaitingPlanApproval' });
  await assert.rejects(
    operator.apply('AdvanceStudyState', { study: { type: 'Study', id: futureStudyId }, toState: 'Executing' }),
    (err) => err.status === 409,
    'Dim 4a: Study -> Executing must fail closed (409) when boundary projection is missing',
  );

  // RBAC + Write-Time Integrity: research-agent MUST be rejected (403) from calling RegisterProtectedWindowBoundary;
  // tampered/partial/expired projections MUST be rejected (409) even for operator/evaluator!
  const validFutureBoundary = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:e2e-future-corpus-v1',
    datasetFamily: FUTURE_FAMILY,
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: genIso,
    boundaryExpiresAt: expIso,
    protectedWindows: [
      { windowId: FUTURE_SEALED_ID, role: 'sealed_holdout', rangeFrom: '2026-12-28T00:00:00.000Z', rangeTo: '2026-12-30T00:00:00.000Z', purgeGapSeconds: 28800 },
      { windowId: FUTURE_FOLD_ID, role: 'validation', rangeFrom: '2026-12-26T00:00:00.000Z', rangeTo: '2026-12-27T00:00:00.000Z', purgeGapSeconds: 28800 },
    ],
    restrictedRefIds: [FUTURE_SEALED_ID, FUTURE_FOLD_ID, FUTURE_OPAQUE_EVAL_ID],
  });
  await assert.rejects(
    research.apply('RegisterProtectedWindowBoundary', validFutureBoundary.actionInput),
    (err) => err.status === 403 || err.status === 409,
    'Dim 4b: research-agent must be forbidden from calling RegisterProtectedWindowBoundary',
  );
  await assert.rejects(
    evaluator.apply('RegisterProtectedWindowBoundary', { ...validFutureBoundary.actionInput, boundaryIntegrityDigest: '0'.repeat(64) }),
    (err) => err.status === 409,
    'Dim 4b: tampered boundaryIntegrityDigest must fail closed (409)',
  );
  await assert.rejects(
    evaluator.apply('RegisterProtectedWindowBoundary', { ...validFutureBoundary.actionInput, boundaryCompleteness: 'partial' }),
    (err) => err.status === 409,
    'Dim 4b: incomplete boundaryCompleteness=partial must fail closed (409)',
  );

  // Publish valid authoritative non-sensitive dynamic boundary projection as independent-evaluator -> HTTP 200, ZERO MAC taint!
  await evaluator.apply('RegisterProtectedWindowBoundary', validFutureBoundary.actionInput);

  // Dimensions 1, 2, 3, and 6 for BOTH `operator` AND `research-agent`!
  for (const [label, client] of [['operator', operator], ['research-agent', research]]) {
    // Dimension 1: Same-family overlap against dynamic future SEALED_HOLDOUT (2026-12-28..30) -> 409!
    await assert.rejects(
      client.apply('RegisterValidationSplit', {
        splitId: `gov:split:e2e-future-overlap-${label}`,
        title: 'Overlaps Future Sealed Window',
        studyRef: futureStudyId,
        datasetFamily: FUTURE_FAMILY,
        role: 'inner_dev',
        frozen: true,
        rangeFrom: '2026-12-28T12:00:00.000Z',
        rangeTo: '2026-12-29T12:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      }),
      (err) => err.status === 409,
      `Dim 1 (${label}): same-family overlap against dynamic future sealed window must fail 409`,
    );

    // Dimension 2: Purge-gap violation (2h before 2026-12-28T00:00Z, inside 8h purgeGapSeconds) -> 409!
    await assert.rejects(
      client.apply('RegisterValidationSplit', {
        splitId: `gov:split:e2e-future-purge-${label}`,
        title: 'Violates 8h Purge Gap',
        studyRef: futureStudyId,
        datasetFamily: FUTURE_FAMILY,
        role: 'inner_dev',
        frozen: true,
        rangeFrom: '2026-12-27T10:00:00.000Z',
        rangeTo: '2026-12-27T22:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      }),
      (err) => err.status === 409,
      `Dim 2 (${label}): purge-gap violation must fail 409`,
    );

    // Dimension 3: Disjoint non-overlapping window (>= 8h before protected windows) -> HTTP 200!
    await client.apply('RegisterValidationSplit', {
      splitId: `gov:split:e2e-future-disjoint-${label}`,
      title: `Disjoint Clean Split (${label})`,
      studyRef: futureStudyId,
      datasetFamily: FUTURE_FAMILY,
      role: label === 'operator' ? 'train' : 'inner_dev',
      frozen: true,
      rangeFrom: label === 'operator' ? '2026-12-20T00:00:00.000Z' : '2026-12-23T00:00:00.000Z',
      rangeTo: label === 'operator' ? '2026-12-22T00:00:00.000Z' : '2026-12-25T12:00:00.000Z',
      knownAt: nowIso,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    });

    // Dimension 6: Clean unmarked CreateLearningDirective SUCCEEDS (200) with ZERO MAC taint,
    // while citing opaque FUTURE_OPAQUE_EVAL_ID FAILS (409) via restrictedRefDigestsJson!
    await client.apply('CreateLearningDirective', {
      directiveId: `gov:dir:e2e-future-clean-${label}`,
      title: `Future Clean Directive (${label})`,
      scope: 'onchain_mev',
      summary: `Clean unmarked rule registered by ${label} alongside future synthetic marked rows.`,
      falsifiedClaim: 'Unpurged future window is valid.',
      recordedAt: nowIso,
      recordedBy: label,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    });
    await assert.rejects(
      client.apply('CreateLearningDirective', {
        directiveId: `gov:dir:e2e-future-opaque-leak-${label}`,
        title: 'Opaque Restricted Ref Leak',
        scope: 'onchain_mev',
        summary: `Cites ${FUTURE_OPAQUE_EVAL_ID} without markings.`,
        falsifiedClaim: 'Baseline failed.',
        recordedAt: nowIso,
        recordedBy: label,
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      }),
      (err) => err.status === 409,
      `Dim 6 (${label}): unmarked directive citing opaque restricted ID must fail 409 via restrictedRefDigestsJson`,
    );
  }

  // Dimension 6 continued: Study -> Executing, RegisterPlaybookProgram, and ConfirmTradingDecisionOutcome succeed (200) with ZERO MAC taint!
  await operator.apply('AdvanceStudyState', { study: { type: 'Study', id: futureStudyId }, toState: 'Executing' });
  const futureEligDirs = (await research.call('ListEligibleResearchDirectives', {})).eligibleDirectives.map((d) => d.directiveId).sort();
  await research.apply('RegisterPlaybookProgram', {
    programId: 'gov:prog:e2e-future-anchor',
    title: 'E2E Future MEV Anchor Program',
    archetype: 'AtomicOnchain',
    paradigm: 'onchain_mev',
    strategyFamily: 'synthetic_future_mev_v1',
    isBaselineAnchor: true,
    objective: 'Clean unmarked program registered alongside synthetic future marked rows.',
    codeDigest: SHA_CODE,
    legFailurePolicy: 'atomic_revert',
    studyRef: futureStudyId,
    addressedDirectiveRefs: futureEligDirs,
  });

  // Seed clean pre_all_costs EvaluationReport on disjoint inner_dev split + verify DecisionLog via Scenario!
  const cleanFutureEvalBatch = await operator.service('submit_stream_batch', {
    source: 'EvaluationReportSource',
    stream: 'e2e-future-clean-eval',
    observedAt: nowIso,
    batchId: `e2e-future-clean-eval-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [{
      key: 'src:eval:e2e-future-clean-dev',
      properties: {
        reportId: 'src:eval:e2e-future-clean-dev',
        title: 'Clean Future Disjoint Inner-Dev Evaluation',
        studyRef: futureStudyId,
        splitRef: 'gov:split:e2e-future-disjoint-research-agent',
        programRef: 'gov:prog:e2e-future-anchor',
        protocolVersion: 'monday.eval.v3.6',
        evaluatorRole: 'independent-evaluator',
        conclusion: 'meets_objectives',
        knownAt: nowIso,
        metrics: { tradeCount: 24, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 32, netReturnBps: 22, meanNetBps: 22, realizedSlippageBps: 2, maxDrawdownPct: 0.8 },
        costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
        evidenceDigest: 'a'.repeat(64),
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    }],
  });
  await waitApplied(cleanFutureEvalBatch.id);

  const researchToken = await env.token('research-agent');
  const evaluatorOwner = digest([ISSUER, TENANT, 'independent-evaluator']);
  const futScenResp = await fetch(`${env.base}/ontology/scenarios`, {
    method: 'POST',
    headers: { authorization: `Bearer ${researchToken}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      requestId: randomUUID(),
      name: 'E2E Future Dynamic Boundary Research Decision',
      description: 'Verify ConfirmTradingDecisionOutcome succeeds with ZERO MAC taint using dynamic boundary projection.',
      organizationId: 'monday',
      ontology: 'MondayV3',
    }),
  });
  assert.equal(futScenResp.ok, true);
  const futScen = await futScenResp.json();
  const futStageRes = await fetch(`${env.base}/ontology/actions`, {
    method: 'POST',
    headers: { authorization: `Bearer ${researchToken}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      action: 'RegisterPlaybookProgram',
      input: {
        programId: 'gov:prog:e2e-future-challenger',
        title: 'E2E Future MEV Challenger Program',
        archetype: 'AtomicOnchain',
        paradigm: 'onchain_mev',
        strategyFamily: 'synthetic_future_mev_v1',
        baselineProgramRef: 'gov:prog:e2e-future-anchor',
        objective: 'Scenario challenger resolving parent future study.',
        codeDigest: SHA_CODE,
        legFailurePolicy: 'atomic_revert',
        studyRef: futureStudyId,
        addressedDirectiveRefs: futureEligDirs,
      },
      requestId: randomUUID(),
      organization: 'monday',
      ontology: 'MondayV3',
      scenarioId: futScen.id,
    }),
  });
  assert.equal(futStageRes.ok, true);
  const futScenRow = (await research.query({ type: 'OntologyScenario', where: { id: futScen.id }, limit: 5 })).items[0];
  await research.apply('SubmitScenarioReview', { id: futScen.id, revision: futScenRow.properties.revision, reviewers: [evaluatorOwner] });
  const futReview = await evaluator.service('inspect_scenario_review', { id: futScen.id });
  await evaluator.apply('ApproveScenarioReview', {
    id: futScen.id,
    revision: futReview.revision,
    snapshot: futReview.snapshot,
    decision: {
      reason: 'Confirm future dynamic boundary verification.',
      alternative: 'Skip.',
      rejectedBecause: 'Required for P0.',
      expectedMetrics: { minMeanNetBps: 5, maxDrawdownPct: 5 },
    },
  });
  const futDec = (await evaluator.query({ type: 'DecisionLog', where: { studyRef: futureStudyId }, limit: 10 })).items
    .find((d) => d.properties?.scenarioId === futScen.id);
  assert.ok(futDec);

  const futObsBatch = await operator.service('submit_stream_batch', {
    source: 'DecisionObservationSource',
    stream: 'e2e-future-clean-obs',
    observedAt: nowIso,
    batchId: `e2e-future-clean-obs-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [{
      key: 'src:obs:e2e-future-clean',
      properties: {
        id: 'src:obs:e2e-future-clean',
        title: 'Clean Future Research Observation',
        decisionId: futDec.ref.id,
        observationDomain: 'research_evaluation',
        studyRef: futureStudyId,
        evaluationReportRef: 'src:eval:e2e-future-clean-dev',
        splitRef: 'gov:split:e2e-future-disjoint-research-agent',
        observedAt: new Date(Date.now() + 2000).toISOString(),
        evidence: 'synthetic',
        metrics: { meanNetBps: 22, maxDrawdownPct: 0.8, tradeCount: 24 },
      },
    }],
  });
  await waitApplied(futObsBatch.id);

  await evaluator.apply('ConfirmTradingDecisionOutcome', {
    decision: { type: 'DecisionLog', id: futDec.ref.id },
    revision: futDec.revision,
    observation: { type: 'DecisionObservation', id: 'src:obs:e2e-future-clean' },
    assessment: 'supported',
    lesson: 'Future disjoint inner_dev verified with dynamic boundary projection and ZERO MAC taint.',
    appliesWhen: 'onchain_mev synthetic_future_corpus',
  });

  // Dimension 4c + Dimension 5: Expired / incomplete / missing-projection / overlapping-future reports injected into live Docker
  // MUST leave RecommendNextResearchAxis(paradigm='onchain_mev') bit-for-bit IDENTICAL for BOTH operator AND research-agent!
  const sliceRec = (r) => ({
    recommendedAxis: r.recommendedAxis,
    recommendedAllocationMode: r.recommendedAllocationMode,
    ranking: r.ranking,
    rationale: r.rationale,
    actualControlRatio: r.actualControlRatio,
    totalScheduledStudies: r.totalScheduledStudies,
    recalledFeedbackIds: r.recalledFeedbackIds,
    recalledDirectiveIds: r.recalledDirectiveIds,
    axes: r.axes,
  });
  const recAsOf = new Date(Date.now() + 60_000).toISOString();
  const recBaseResearch = await research.call('RecommendNextResearchAxis', { paradigm: 'onchain_mev', asOf: recAsOf });
  const recBaseOp = await operator.call('RecommendNextResearchAxis', { paradigm: 'onchain_mev', asOf: recAsOf });
  assert.deepEqual(sliceRec(recBaseOp), sliceRec(recBaseResearch), 'Dim 5: operator & research-agent must match bit-for-bit before injection');
  assert.equal(recBaseResearch.axes.find((a) => a.axis === 'horizon').wins, 1);

  // Inject: (1) expired-projection family, (2) missing-projection family, (3) incomplete-projection family, (4) overlapping future split via stream
  const expiredFam = 'monday.synthetic_e2e_expired.v1';
  const incompleteFam = 'monday.synthetic_e2e_incomplete.v1';
  const missingFam = 'monday.synthetic_e2e_missing.v1';
  const expPayload = buildProtectedWindowBoundaryPayload({
    boundaryId: 'src:boundary:e2e-expired',
    datasetFamily: expiredFam,
    boundaryAuthorityProducer: 'proerror77/monday',
    boundaryGeneratedAt: new Date(nowMs - 7200_000).toISOString(),
    boundaryExpiresAt: new Date(nowMs - 3600_000).toISOString(),
    protectedWindows: [],
  }).validationSplitProperties;
  const incPayload = {
    ...buildProtectedWindowBoundaryPayload({
      boundaryId: 'src:boundary:e2e-incomplete',
      datasetFamily: incompleteFam,
      boundaryAuthorityProducer: 'proerror77/monday',
      boundaryGeneratedAt: genIso,
      boundaryExpiresAt: expIso,
      protectedWindows: [],
    }).validationSplitProperties,
    boundaryCompleteness: 'partial',
  };
  for (const [sid, fam, axis] of [
    ['gov:study:e2e-expired-inj', expiredFam, 'model_family'],
    ['gov:study:e2e-incomplete-inj', incompleteFam, 'calibration'],
    ['gov:study:e2e-missing-inj', missingFam, 'data_readiness'],
    ['gov:study:e2e-overlap-inj', FUTURE_FAMILY, 'representation'],
  ]) {
    await research.apply('CreateStudy', {
      studyId: sid,
      title: `Injected Bad Study ${sid}`,
      owner: 'research-agent',
      paradigm: 'onchain_mev',
      hypothesisAxis: axis,
      researchAllocationMode: 'bandit_guided',
      datasetFamily: fam,
      problem: 'Negative invariance injection.',
      targetMetric: 'meanNetBps',
      targetThreshold: 5.0,
    });
  }
  // Step 5a: Inject expired-projection, missing-projection, and overlapping-future splits/reports FIRST
  // and prove 100% bit-for-bit invariance on ALL fields (including recalledDirectiveIds & rationale) for BOTH operator & research-agent!
  const injNonCorruptSplitsBatch = await operator.service('submit_stream_batch', {
    source: 'ValidationSplitSource',
    stream: 'e2e-future-neg-splits',
    observedAt: nowIso,
    batchId: `e2e-future-neg-splits-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [
      { key: expPayload.splitId, properties: expPayload },
      {
        key: 'src:split:e2e-expired-inj',
        properties: { splitId: 'src:split:e2e-expired-inj', title: 'Expired Fam Split', studyRef: 'gov:study:e2e-expired-inj', datasetFamily: expiredFam, role: 'inner_dev', frozen: true, rangeFrom: '2026-06-01T00:00:00.000Z', rangeTo: '2026-06-10T00:00:00.000Z', dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [] },
      },
      {
        key: 'src:split:e2e-missing-inj',
        properties: { splitId: 'src:split:e2e-missing-inj', title: 'Missing Fam Split', studyRef: 'gov:study:e2e-missing-inj', datasetFamily: missingFam, role: 'inner_dev', frozen: true, rangeFrom: '2026-06-01T00:00:00.000Z', rangeTo: '2026-06-10T00:00:00.000Z', dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [] },
      },
      {
        key: 'src:split:e2e-overlap-inj',
        properties: { splitId: 'src:split:e2e-overlap-inj', title: 'Overlapping Future Split', studyRef: 'gov:study:e2e-overlap-inj', datasetFamily: FUTURE_FAMILY, role: 'inner_dev', frozen: true, rangeFrom: '2026-12-28T06:00:00.000Z', rangeTo: '2026-12-29T06:00:00.000Z', dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [] },
      },
    ],
  });
  await waitApplied(injNonCorruptSplitsBatch.id);

  const injNonCorruptEvalsBatch = await operator.service('submit_stream_batch', {
    source: 'EvaluationReportSource',
    stream: 'e2e-future-neg-evals',
    observedAt: nowIso,
    batchId: `e2e-future-neg-evals-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [
      ['src:eval:e2e-expired-inj', 'gov:study:e2e-expired-inj', 'src:split:e2e-expired-inj'],
      ['src:eval:e2e-missing-inj', 'gov:study:e2e-missing-inj', 'src:split:e2e-missing-inj'],
      ['src:eval:e2e-overlap-inj', 'gov:study:e2e-overlap-inj', 'src:split:e2e-overlap-inj'],
    ].map(([rid, sid, spid]) => ({
      key: rid,
      properties: {
        reportId: rid,
        title: `Injected Bad Report ${rid}`,
        studyRef: sid,
        splitRef: spid,
        protocolVersion: 'monday.eval.v3.6',
        evaluatorRole: 'independent-evaluator',
        conclusion: 'meets_objectives',
        metrics: { tradeCount: 50, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 90, netReturnBps: 80, meanNetBps: 80, realizedSlippageBps: 2, maxDrawdownPct: 0.2 },
        costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
        evidenceDigest: 'd'.repeat(64),
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    })),
  });
  await waitApplied(injNonCorruptEvalsBatch.id);

  const recAfterResearch = await research.call('RecommendNextResearchAxis', { paradigm: 'onchain_mev', asOf: recAsOf });
  const recAfterOp = await operator.call('RecommendNextResearchAxis', { paradigm: 'onchain_mev', asOf: recAsOf });
  assert.deepEqual(sliceRec(recAfterResearch), sliceRec(recBaseResearch), 'Dim 5 Live E2E (research-agent): restricted/expired/missing/overlapping injections must cause bit-for-bit ZERO change');
  assert.deepEqual(sliceRec(recAfterOp), sliceRec(recBaseOp), 'Dim 5 Live E2E (operator): restricted/expired/missing/overlapping injections must cause bit-for-bit ZERO change');

  // Step 5b: Inject structurally incomplete/corrupted boundary projection (`incPayload`) and prove:
  //   - RegisterValidationSplit rejects both expired & incomplete families (409),
  //   - Bandit axes/wins/ranking remain unchanged, AND
  //   - Round-7 P1-2 fail-closed directive interlock rejects CreateLearningDirective (409) & quarantines directives!
  const injCorruptBatch = await operator.service('submit_stream_batch', {
    source: 'ValidationSplitSource',
    stream: 'e2e-future-neg-corrupt-splits',
    observedAt: nowIso,
    batchId: `e2e-future-neg-corrupt-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [
      { key: incPayload.splitId, properties: incPayload },
      {
        key: 'src:split:e2e-incomplete-inj',
        properties: { splitId: 'src:split:e2e-incomplete-inj', title: 'Incomplete Fam Split', studyRef: 'gov:study:e2e-incomplete-inj', datasetFamily: incompleteFam, role: 'inner_dev', frozen: true, rangeFrom: '2026-06-01T00:00:00.000Z', rangeTo: '2026-06-10T00:00:00.000Z', dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [] },
      },
    ],
  });
  await waitApplied(injCorruptBatch.id);
  const injCorruptEvalBatch = await operator.service('submit_stream_batch', {
    source: 'EvaluationReportSource',
    stream: 'e2e-future-neg-corrupt-evals',
    observedAt: nowIso,
    batchId: `e2e-future-neg-corrupt-eval-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [{
      key: 'src:eval:e2e-incomplete-inj',
      properties: {
        reportId: 'src:eval:e2e-incomplete-inj',
        title: 'Injected Incomplete Projection Report',
        studyRef: 'gov:study:e2e-incomplete-inj',
        splitRef: 'src:split:e2e-incomplete-inj',
        protocolVersion: 'monday.eval.v3.6',
        evaluatorRole: 'independent-evaluator',
        conclusion: 'meets_objectives',
        metrics: { tradeCount: 50, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 90, netReturnBps: 80, meanNetBps: 80, realizedSlippageBps: 2, maxDrawdownPct: 0.2 },
        costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
        evidenceDigest: 'd'.repeat(64),
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    }],
  });
  await waitApplied(injCorruptEvalBatch.id);

  for (const [badSid, badFam] of [['gov:study:e2e-expired-inj', expiredFam], ['gov:study:e2e-incomplete-inj', incompleteFam]]) {
    await assert.rejects(
      research.apply('RegisterValidationSplit', {
        splitId: `gov:split:e2e-reject-${badFam.slice(-8)}`,
        title: 'Must Reject Expired/Incomplete Boundary Family',
        studyRef: badSid,
        datasetFamily: badFam,
        role: 'train',
        frozen: true,
        rangeFrom: '2026-05-01T00:00:00.000Z',
        rangeTo: '2026-05-10T00:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      }),
      (err) => err.status === 409,
    );
  }
  await assert.rejects(
    operator.apply('CreateLearningDirective', {
      directiveId: 'gov:dir:e2e-blocked-by-corrupt-proj',
      title: 'Blocked Under Corrupted Projection',
      scope: 'onchain_mev',
      summary: 'Should fail closed while structurally incomplete projection exists.',
      falsifiedClaim: 'None',
      recordedAt: nowIso,
      recordedBy: 'operator',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }),
    (err) => err.status === 409,
    'Round-7 P1-2 Live E2E: CreateLearningDirective must fail closed (409) when a corrupted/incomplete projection exists',
  );
  const recAfterCorruptResearch = await research.call('RecommendNextResearchAxis', { paradigm: 'onchain_mev', asOf: recAsOf });
  const recAfterCorruptOp = await operator.call('RecommendNextResearchAxis', { paradigm: 'onchain_mev', asOf: recAsOf });
  const dirAfterCorruptResearch = await research.call('ListEligibleResearchDirectives', { asOf: recAsOf });
  const knAfterCorruptResearch = await research.call('QueryResearchKnowledgeNetwork', { asOf: recAsOf, paradigm: 'onchain_mev', queryText: 'mev' });
  // P2-R3-3 uniform cross-family corrupted boundary fail-closed across ALL 3 entrypoints (matching CanCreateLearningDirective):
  assert.equal(recAfterCorruptResearch.totalScheduledStudies, 0, 'P2-R3-3 Live E2E: corrupted projection must fail closed uniformly in RecommendNextResearchAxis (research-agent)');
  assert.equal(recAfterCorruptOp.totalScheduledStudies, 0, 'P2-R3-3 Live E2E: corrupted projection must fail closed uniformly in RecommendNextResearchAxis (operator)');
  assert.deepEqual(recAfterCorruptResearch.recalledFeedbackIds, []);
  assert.deepEqual(recAfterCorruptOp.recalledFeedbackIds, []);
  assert.deepEqual(recAfterCorruptResearch.recalledDirectiveIds, [], 'Round-7 P1-2 Live E2E: corrupted projection must quarantine directives fail-closed');
  assert.deepEqual(recAfterCorruptOp.recalledDirectiveIds, [], 'Round-7 P1-2 Live E2E (operator): corrupted projection must quarantine directives fail-closed');
  assert.equal(dirAfterCorruptResearch.eligibleCount, 0, 'P2-R3-3 Live E2E: corrupted projection must fail closed uniformly in ListEligibleResearchDirectives');
  assert.equal(knAfterCorruptResearch.similarHypotheses.length, 0, 'P2-R3-3 Live E2E: corrupted projection must fail closed uniformly in QueryResearchKnowledgeNetwork');
  assert.deepEqual(knAfterCorruptResearch.researchGuidance.requiredDirectives, []);
});

test('funding shadow replan needs an independent review and a current receipt', { timeout: 90_000 }, async () => {
  const { fundingClient, reviewFundingScan } = await import('../../research-pipeline/paper_engine/funding-shadow-replan.mjs');
  const { createHash } = await import('node:crypto');
  const token = await env.token('operator');
  const knownAt = new Date().toISOString();
  const opportunityId = 'src:opp:funding-arb:slot-01';
  const mandateId = 'gov:mandate:gcp-funding-arb-shadow-v2';
  const programRef = 'src:program:funding-test';
  const identity = [mandateId, programRef, 'asset', ['buy', 'long'], ['sell', 'short']];
  const path = createHash('sha256').update(JSON.stringify(identity)).digest('hex');
  const sample = { opportunityId, identity, path, knownAt, evidenceDigest: SHA_CODE,
    estimatedEdgeBps: 30, estimatedCostBps: 20, riskState: 'bounded' };
  const principal = { assetId: 'USDT', amount: '500' };
  const seed = async (source, rows) => {
    const batch = await operator.service('submit_stream_batch', {
      source, rows, observedAt: knownAt, stream: 'e2e-funding', batchId: randomUUID(), mode: 'stream',
    });
    for (let i = 0; i < 60; i++) {
      const status = await operator.service('index_status', { id: batch.id });
      if (status.state === 'applied') return;
      assert.notEqual(status.state, 'failed', JSON.stringify(status));
      await new Promise(resolve => setTimeout(resolve, 200));
    }
    assert.fail('Missing index readback for ' + source);
  };
  await seed('TradingMandateSource', [{ key: mandateId, properties: {
    title: 'Funding shadow', programRef, portfolioRef: 'src:portfolio:test', riskPolicyRef: 'src:risk:test',
    state: 'ShadowProbing', environment: 'shadow', desiredState: 'active', observedState: 'active',
    syncDriftStatus: 'in_sync', allocatedCapital: principal, computeEndpointResourceId: 'gcp-monday-funding-scorer',
    requestedBy: 'operator', configDigest: SHA_CODE,
  } }]);
  await seed('OpportunitySource', [{ key: opportunityId, properties: {
    title: 'Funding A/B', programRef, mandateRef: mandateId, opportunityFamily: 'funding_arb',
    principal, knownAt, detectedAt: knownAt, evidenceDigest: SHA_CODE, isBenchmark: false, executable: false,
    estimatedEdgeBps: 30, estimatedCostBps: 20, riskState: 'bounded', rejectionReason: 'none',
    costCoverage: 'complete', costBreakdown: { coverage: 'complete', venueFeeBps: 15, slippageBps: 5,
      networkFeeBps: 0, financingBps: 0, totalCostBps: 20 },
  } }]);
  await seed('OpportunityLegSource', ['buy', 'sell'].map((side, legIndex) => ({
    key: 'src:leg:funding-test:' + side, properties: {
      title: side, side, legIndex, opportunityRef: opportunityId, marketRef: 'src:market:' + side,
      size: principal, entryPrice: '1', entryAt: knownAt,
    },
  })));
  await operator.apply('RelateV3DomainRecords', { domain: 'Opportunity', objectTypes: ['OpportunityLeg'], objectIds: ['src:leg:funding-test:buy','src:leg:funding-test:sell'], relationNames: ['opportunity'] });
  const read = async () => (await operator.query({ type: 'Opportunity', where: { opportunityId } })).items[0].properties;
  const triage = await fundingClient(env.base, token)('functions', { organization: 'monday', ontology: 'MondayV3',
    function: 'ValidateFundingArbTriage', input: { opportunity: { type: 'Opportunity', id: opportunityId } } });
  assert.equal(triage.recommendedDisposition, 'shadow_candidate', JSON.stringify(triage));
  // The isolated test has no external scorer. All views, Actions, reviews and reads use the real gateway.
  const endpoint = { id: randomUUID(), name: 'gcp-monday-funding-scorer', version: '1.0.0', status: 'active' };
  const receipt = { id: randomUUID(), status: 'succeeded', completedAt: knownAt, idempotencyKey: 'auto-score-v2-' + SHA_CODE,
    ontology: 'MondayV3', endpointId: endpoint.id, inputDigest: digest({ opportunityId, estimatedEdgeBps: 30,
      estimatedCostBps: 20, costMultiplier: 1.5, extraSlippageBps: 5, legCount: 2, pausedCorridorCount: 0 }),
    result: { scorerVersion: 'monday-funding-scorer-v1.0.0', opportunityId, baseNetBps: 10, stressedNetBps: -5, executable: false } };
  const workflow = { runId: randomUUID(), opportunityId, state: 'completed', evidenceDigest: SHA_CODE,
    requestId: 'auto-screen-1-' + SHA_CODE };
  const pending = [{ sample, opportunityId, invocationId: receipt.id }];
  const gateway = (request = fundingClient(env.base, token)) => (path, body) => {
    if (path === 'services/get_compute_invocation') {
      assert.equal(body.invocationId, receipt.id);
      return receipt;
    }
    if (path === 'services/list_compute_endpoints') return { items: [endpoint] };
    return request(path, body);
  };
  const reviewer = digest([ISSUER, TENANT, 'independent-evaluator']);
  const readMandate = () => ({ mandateId, observedState: 'active', hardRiskEnvelope: { maxSlippageBps: 5, allowLiveExecution: false } });
  const scan = { reviewer, top: [sample], pending, readMandate };
  const run = () => reviewFundingScan({ ...scan, request: gateway(), workflows: [workflow] });
  const proposed = await run();
  assert.equal(proposed.state, 'in-review');
  assert.equal(proposed.before, 'shadow_candidate');
  assert.equal(proposed.proposed, 'reject_cost_exceeds_edge');
  assert.equal(proposed.workflowRunId, workflow.runId);
  assert.equal(proposed.invocationId, receipt.id);
  assert.deepEqual(await run(), proposed);
  assert.equal((await read()).riskState, 'bounded');
  const { id } = proposed;
  const savedReview = JSON.parse(JSON.stringify({ id, workflows: [workflow] }));
  const resume = (request = gateway()) => reviewFundingScan({ ...scan, request, savedReview, resumeId: id });
  await assert.rejects(resume(), /approval required/);
  const { revision, snapshot } = await evaluator.service('inspect_scenario_review', { id });
  await assert.rejects(operator.apply('ApproveScenarioReview', { id, revision, snapshot }));
  await evaluator.apply('ApproveScenarioReview', { id, revision, snapshot });
  assert.equal((await read()).riskState, 'bounded');
  // The slot can rotate after the vote. Refuse even an approved diff with a different source digest.
  let reads = 0;
  const original = gateway();
  const rotated = async (path, body) => {
    const response = await original(path, body);
    if (path === 'query' && body.query.type === 'Opportunity' && ++reads === 2) {
      response.items[0].properties.evidenceDigest = 'c'.repeat(64);
    }
    return response;
  };
  await assert.rejects(resume(rotated), /snapshot changed/);
  assert.equal((await read()).riskState, 'bounded');
  assert.equal((await run()).state, 'approved');
  assert.equal((await read()).riskState, 'bounded');
  const applied = await resume();
  assert.equal(applied.id, proposed.id);
  assert.equal(applied.state, 'merged');
  assert.equal(applied.after, proposed.proposed);
  const accepted = await read();
  assert.equal(accepted.executable, false);
  assert.equal(accepted.rejectionReason, 'cost_exceeds_edge');
  assert.equal(accepted.estimatedCostBps, 20);
});

test('Market agent can revise an estimate but only the operator can directly certify complete cost coverage', async () => {
  const opportunityId = 'gov:opp:coverage';
  const opportunity = { type: 'Opportunity', id: opportunityId };
  await seedGovernanceFixture(operator, 'OpportunitySource', opportunityId, {
    opportunityId, title: 'Isolated cost estimate', principal: { assetId: 'USDT', amount: '10' },
    opportunityFamily: 'funding_arb', knownAt: AT, detectedAt: AT, evidenceDigest: SHA_CODE,
    isBenchmark: false, executable: false, estimatedEdgeBps: 20, estimatedCostBps: 5,
    costCoverage: 'partial', costBreakdown: { coverage: 'partial', totalCostBps: 5 },
  });
  const partial = V3_AUTOMATE_RULES.find(r => r.name === 'ReviewPartialCostOpportunity').rule.query;
  assert.ok((await operator.query(partial)).items.some(row => row.ref.id === opportunityId), 'omitted riskState stays eligible');
  const read = async () => (await marketAgent.query({ type: 'Opportunity', where: { opportunityId } })).items[0];
  const input = { opportunity, venueFeeBps: 4, networkFeeBps: 1, slippageBps: 1, totalCostBps: 6,
    coverage: 'partial', expectedRevision: (await read()).revision };
  await assert.rejects(marketAgent.apply('UpdateOpportunityCostAssumption', { ...input, totalCostBps: -1 }), err => err.status === 400);
  await marketAgent.apply('UpdateOpportunityCostAssumption', input);
  const revised = await read();
  assert.equal(revised.properties.estimatedCostBps, 6);
  const certify = { ...input, expectedRevision: revised.revision, coverage: 'complete' };
  await assert.rejects(marketAgent.apply('UpdateOpportunityCostAssumption', certify), err => err.status === 409);
  assert.equal((await read()).properties.costCoverage, 'partial');
  await operator.apply('UpdateOpportunityCostAssumption', certify);
  assert.equal((await read()).properties.costCoverage, 'complete');
});

test('PostgreSQL reconciliation reports restricted and managed grant removals exactly once', async () => {
  const loaded = loadBuiltMondayV3Package();
  const reconcile = () => reconcileMondayV3RoleGrants({ loaded, opts: { project: env.project, port: env.port } });
  await reconcile(); // Establish the installer baseline after Docker bootstrap.
  const subject = digest([ISSUER, TENANT, 'market-intelligence-agent']);
  const stale = [
    { subject, resource: 'MondayV3/function/QueryFactorFactoryStatus', permission: 'execute_function' },
    { subject, resource: 'MondayV3/function/CompileMandateToRustBundle', permission: 'execute_function' },
    { subject, resource: 'MondayV3/datasource/OpportunitySource', permission: 'ingest_source' },
  ];
  psqlSuper('monday', `
    INSERT INTO eigos_monday.resource_grants(subject, resource, permission)
    SELECT subject, resource, permission FROM jsonb_to_recordset('${JSON.stringify(stale)}'::jsonb)
      AS g(subject text, resource text, permission text)
  `);
  const result = await reconcile();
  assert.equal(result.revokedStaleGrantsCount, stale.length);
  assert.deepEqual(new Set(result.revokedStaleGrants), new Set(stale));
  assert.equal(psqlSuper('monday', `
    SELECT count(*) FROM eigos_monday.resource_grants
    WHERE subject = '${subject}' AND resource IN (${stale.map(g => "'" + g.resource + "'").join(',')})
  `), '0');
  const repeated = await reconcile();
  assert.equal(repeated.revokedStaleGrantsCount, 0);
  assert.deepEqual(repeated.revokedStaleGrants, []);
});

test('MondayV3 P1 Research Knowledge Network: Isolated Docker E2E proof, with/without recall diff, idempotency, MAC/containment invariance, PIT time-travel, and zero-taint write regression', { timeout: 420_000 }, async () => {
  // Release top-level `env` (used only by tests 1..6) so only one Compose stack runs at a time.
  env.reset({ quiet: true });
  const { runIsolatedP1KnowledgeNetworkProof } = await import('../../research-pipeline/v3-rsi/p1-knowledge-network-driver.mjs');
  const p1Backups = mkdtempSync(join(tmpdir(), 'monday-v3-p1-e2e-backups-'));
  const p1Env = environment('monday-foundry-v3-p1-e2e', 3397, { backups: p1Backups });
  try {
    p1Env.reset({ quiet: true });
    await p1Env.up({ quiet: true, solution: 'solution-v3/package' });
    const [opTok, resTok, evalTok] = await Promise.all([
      p1Env.token('operator'),
      p1Env.token('research-agent'),
      p1Env.token('independent-evaluator'),
    ]);
    const mk = (token) => unifiedClient({
      baseUrl: p1Env.base,
      token,
      organization: 'monday',
      ontology: 'MondayV3',
    });
    const proof = await runIsolatedP1KnowledgeNetworkProof({
      baseUrl: p1Env.base,
      operator: mk(opTok),
      research: mk(resTok),
      evaluator: mk(evalTok),
      researchToken: resTok,
      evaluatorOwner: digest([ISSUER, TENANT, 'independent-evaluator']),
    });
    assert.equal(proof.schema, 'monday.v3.p1_knowledge_network_proof.v1');
    assert.equal(proof.nextStudyExecutionInput.createdStudyId, 'gov:study:p1-funding-next-round-knowledge-guided');
    assert.ok(proof.knowledgeNetworkReadback.evidencePaths.length >= 4 && proof.knowledgeNetworkReadback.evidencePaths.length <= 128);
    assert.deepEqual(proof.pureHistoricalOnlyProof.excludedFailureArms, ['Arm0_Unguided_Taker_8h']);
    assert.equal(proof.pureHistoricalOnlyProof.uncertainty.historicalVerifiedTrades, 91);
    assert.ok(proof.knowledgeRecallDecisionDiff.changedFields.includes('excludedFailureArms'));
    assert.deepEqual(proof.knowledgeRecallDecisionDiff.addedExcludedFailureArms, ['Arm0_Unguided_Taker_8h']);
    assert.deepEqual(proof.knowledgeRecallDecisionDiff.addedSyntheticExcludedArms, ['H9_Synthetic_TakerSweep_8h']);
    assert.equal(proof.negativeAndInvarianceProofs.idempotency.repeatedQueryRawJsonBitForBitIdentical, true);
    assert.equal(proof.negativeAndInvarianceProofs.permissionsAndContainmentInvariance.researchAgentRawJsonBitForBitZeroChange, true);
    assert.equal(proof.negativeAndInvarianceProofs.permissionsAndContainmentInvariance.researchAgentIncludeContainmentAuditDeniedRawJsonIdentical, true);
    assert.equal(proof.negativeAndInvarianceProofs.permissionsAndContainmentInvariance.privilegedOperatorDefaultRawJsonBitForBitZeroChange, true);
    assert.equal(proof.negativeAndInvarianceProofs.pitAsOfTimeTravel.researchAgentRawJsonBitForBitZeroChangeAtAsOfCurrent, true);
    assert.equal(proof.negativeAndInvarianceProofs.pitAsOfTimeTravel.privilegedOperatorRawJsonBitForBitZeroChangeAtAsOfCurrent, true);
    assert.equal(proof.negativeAndInvarianceProofs.pitAsOfTimeTravel.endToEndPlannerResearchAgentBitForBitZeroChangeAcrossAll6FutureClasses, true);
    assert.equal(proof.negativeAndInvarianceProofs.pitAsOfTimeTravel.endToEndPlannerOperatorBitForBitZeroChangeAcrossAll6FutureClasses, true);
    assert.equal(proof.negativeAndInvarianceProofs.pitAsOfTimeTravel.cross3EntrypointBoundaryRefreshConsistentAtHistoricalAsOf, true);
    assert.equal(proof.negativeAndInvarianceProofs.pitAsOfTimeTravel.cross3EntrypointBoundaryExpiryFailClosedAtPastAndCurrentAsOf, true);
    assert.equal(proof.negativeAndInvarianceProofs.pitAsOfTimeTravel.malformedAsOfRejectedAcrossAll3EntrypointsAndRunners, true);
    assert.equal(proof.negativeAndInvarianceProofs.pitAsOfTimeTravel.explicitNullAsOfRejectedAcrossAll3EntrypointsAndRunners, true);
    assert.equal(proof.negativeAndInvarianceProofs.pitAsOfTimeTravel.standaloneReportPendingDecisionInvarianceAndPositiveCaseVerified, true);
    assert.equal(proof.negativeAndInvarianceProofs.pitAsOfTimeTravel.monotonicTimeTravelCleanFutureAdmittedAtLaterAsOf, true);
    assert.equal(proof.negativeAndInvarianceProofs.syntheticIsolationProof.historicalVerifiedTradesUnchangedAt91, true);
    assert.equal(proof.negativeAndInvarianceProofs.syntheticIsolationProof.epistemicUncertaintyUnchangedAfterSyntheticInjection, true);
    assert.equal(proof.negativeAndInvarianceProofs.syntheticIsolationProof.lowAggregateTradeCountFlagRetained, true);
    assert.equal(proof.negativeAndInvarianceProofs.writeGuardMacZeroTaintRegression.operatorUnmarkedWriteSucceededAlongsideMarkedRows, true);
  } finally {
    p1Env.reset({ quiet: true });
    rmSync(p1Backups, { recursive: true, force: true });
  }
});

test('MondayV3 P2 R28 Factor Assets & Lineage: Isolated Docker E2E proof, immutability, failure retention, cross-model lineage, and all 5 negative tests', { timeout: 420_000 }, async () => {
  // Release top-level `env` (used only by tests 1..6) so only one Compose stack runs at a time.
  env.reset({ quiet: true });
  const { runIsolatedP2R28FactorAssetsProof } = await import('../../research-pipeline/v3-rsi/p2-r28-factor-proof-driver.mjs');
  const p2Backups = mkdtempSync(join(tmpdir(), 'monday-v3-p2-e2e-backups-'));
  const p2Env = environment('monday-foundry-v3-p2-e2e', 3398, { backups: p2Backups });
  try {
    p2Env.reset({ quiet: true });
    await p2Env.up({ quiet: true, solution: 'solution-v3/package' });
    const [opTok, resTok, evalTok, opsTok, riskTok] = await Promise.all([
      p2Env.token('operator'),
      p2Env.token('research-agent'),
      p2Env.token('independent-evaluator'),
      p2Env.token('trading-operations-agent'),
      p2Env.token('portfolio-risk-agent'),
    ]);
    const mk = (token) => unifiedClient({
      baseUrl: p2Env.base,
      token,
      organization: 'monday',
      ontology: 'MondayV3',
    });
    // The P2 driver attests its LGBM anchor after the baseline cutoff. Supply the
    // corresponding report via the same isolated operator and preserve that cutoff.
    await seedEvaluationReport(mk(opTok), {
      reportId: 'src:eval:p2-lgbm-attestation', programRef: 'gov:prog:p2-r28-arm1-lgbm-xs-3seed',
      studyRef: 'gov:study:p2-r28-factor-assets', splitRef: 'gov:split:p2-r28-inner-dev-2026-08-11',
      knownAt: '2026-09-16T00:00:00.000Z', sealedEvaluationHash: digestReplay('p2:r1:sealed:attestation:lgbm'),
      evidenceDigest: digestReplay('p2:r1:sealed:attestation:evidence'),
    });
    const proof = await runIsolatedP2R28FactorAssetsProof({
      baseUrl: p2Env.base,
      operator: mk(opTok),
      research: mk(resTok),
      evaluator: mk(evalTok),
      tradingOps: mk(opsTok),
      portfolioRisk: mk(riskTok),
    });
    assert.equal(proof.schema, 'monday.v3.p2_r28_factor_assets_proof.v1');
    assert.equal(proof.historicalFacts.auditedCounts.rawFactorCount, 26);
    assert.equal(proof.historicalFacts.auditedCounts.derivedFeatureCount, 52);
    assert.equal(proof.positiveFlowReadback.idempotency.factorRevisionUnchanged, true);
    assert.equal(proof.positiveFlowReadback.idempotency.factorVersionRevisionUnchanged, true);
    assert.equal(proof.positiveFlowReadback.forwardQuerySummaryAtBaseline.versionCount, 2);
    assert.equal(proof.positiveFlowReadback.forwardQuerySummaryAtBaseline.supportedVersionCount, 1);
    assert.equal(proof.positiveFlowReadback.forwardQuerySummaryAtBaseline.falsifiedRetainedVersionCount, 1);
    assert.deepEqual(proof.positiveFlowReadback.forwardQuerySummaryAtBaseline.distinctModelFamilies, ['lightgbm_3seed', 'xs_asset_transformer_3seed']);
    assert.equal(proof.negativeTestsProof.versionMutationBlocked409AndBitForBitUntouched, true);
    assert.equal(proof.negativeTestsProof.duplicateRegistrationBlocked409.duplicateFactorDefinitionDifferentId, true);
    assert.equal(proof.negativeTestsProof.duplicateRegistrationBlocked409.duplicateFactorVersionDifferentId, true);
    assert.equal(proof.negativeTestsProof.unauthorizedPrincipalBlocked403.tradingOpsRegisterFactorRejected, true);
    assert.equal(proof.negativeTestsProof.unauthorizedPrincipalBlocked403.portfolioRiskRegisterFactorVersionRejected, true);
    assert.equal(proof.negativeTestsProof.unauthorizedPrincipalBlocked403.researchAgentRecordFactorEvaluationRejected, true);
    assert.equal(proof.negativeTestsProof.pitAsOfAndMacInvariance.researchAgentForwardRawJsonBitForBitIdentical, true);
    assert.equal(proof.negativeTestsProof.pitAsOfAndMacInvariance.operatorForwardRawJsonBitForBitIdentical, true);
    assert.equal(proof.negativeTestsProof.pitAsOfAndMacInvariance.researchAgentReverseRawJsonBitForBitIdentical, true);
    assert.equal(proof.negativeTestsProof.pitAsOfAndMacInvariance.operatorReverseRawJsonBitForBitIdentical, true);
    assert.equal(proof.negativeTestsProof.pitAsOfAndMacInvariance.operatorCleanWriteAlongsideMarkedRowsZeroMacTaint, true);
    assert.equal(proof.negativeTestsProof.blindReviewRound1Regressions.p0_1_factorStatusLedgerPitAll4VectorsVerified, true);
    assert.equal(proof.negativeTestsProof.blindReviewRound1Regressions.p0_2_futureSealedAttestationNoTimingSideChannelVerified, true);
    assert.equal(proof.negativeTestsProof.blindReviewRound1Regressions.p0_3_updateStatusHoldoutOverlapAndLeakScreeningVerified, true);
    assert.equal(proof.negativeTestsProof.blindReviewRound1Regressions.p0_3_recordEvalLeakScreeningVerified, true);
    assert.equal(proof.negativeTestsProof.blindReviewRound1Regressions.p0_3_operatorZeroTaintAll5WriteActionsVerified, true);
    assert.equal(proof.negativeTestsProof.blindReviewRound1Regressions.p1_1_evalLedgerImmutabilityVerified, true);
    assert.equal(proof.negativeTestsProof.blindReviewRound1Regressions.p1_1_invalidAndConflictingCreatedAtRejected409, true);
    assert.equal(proof.negativeTestsProof.blindReviewRound1Regressions.p1_1_versionBeforeParentKnownAtRejected409, true);
    assert.equal(proof.negativeTestsProof.blindReviewRound1Regressions.p1_1_consumptionReplayMetadataDriftRejected409, true);
    assert.equal(proof.negativeTestsProof.blindReviewRound1Regressions.p1_2_recursiveConfigSeparationAndMixedMatrixVectorRejected409, true);
    assert.equal(proof.complianceBlockerReport.case, 'Case B');
    assert.equal(proof.complianceBlockerReport.zeroRestrictedDataBytesDownloaded, true);
    assert.ok(proof.complianceBlockerReport.protectedWindowsAudit.length >= 15);
    assert.ok(proof.complianceBlockerReport.checkedGcsObjects.length >= 10);
    assert.equal(proof.negativeTestsProof.coordinatorRound2Regressions.blocker1NoFabricatedFragmentOrStaleSha, true);
    assert.equal(proof.negativeTestsProof.coordinatorRound2Regressions.blocker2ComplianceBlockerAuditComplete, true);
    assert.equal(proof.negativeTestsProof.coordinatorRound2Regressions.blocker3NestedForbiddenKeys17to24Rejected409, true);
    assert.equal(proof.negativeTestsProof.coordinatorRound2Regressions.blocker3BenignDepth25OverflowFailClosed409, true);
    assert.equal(proof.negativeTestsProof.pr151CodexThreadRegressions.thread2NoUnboundedFactorVersionFactorRelationVerified, true);
    assert.equal(proof.negativeTestsProof.pr151CodexThreadRegressions.thread3RepeatedFalsificationAtomicSingleLinkReplacementAndOperatorZeroTaintVerified, true);
    assert.equal(proof.negativeTestsProof.pr151CodexThreadRegressions.thread4OutOfOrderEvaluationNoRegressionAndReplayIdempotentVerified, true);
    assert.equal(proof.negativeTestsProof.pr151CodexThreadRegressions.thread4SameTimestampOrderIndependenceDeterminismVerified, true);
    assert.equal(proof.negativeTestsProof.pr151CodexThreadRegressions.thread5UnscopedVersionStudyIdLineageFilteringVerified, true);
    assert.equal(proof.negativeTestsProof.pr151FinalPolishRegressions.latestVersionChronologyNewerFirstThenOlderPreservedVerified, true);
    assert.equal(proof.negativeTestsProof.pr151FinalPolishRegressions.latestVersionChronologySameTimestampOrderIndependenceVerified, true);
    assert.equal(proof.negativeTestsProof.pr151FinalPolishRegressions.latestVersionChronologyIdempotentReplayZeroRevisionBumpVerified, true);
    assert.equal(proof.negativeTestsProof.pr151FinalPolishRegressions.latestVersionChronologyOperatorZeroMacTaintVerified, true);
    if (process.env.P2_PROOF_OUT) {
      const { writeFileSync } = await import('node:fs');
      writeFileSync(process.env.P2_PROOF_OUT, JSON.stringify(proof, null, 2) + '\n', 'utf8');
    }
  } finally {
    p2Env.reset({ quiet: true });
    rmSync(p2Backups, { recursive: true, force: true });
  }
});

test('MondayV3 AlphaPilot HistoricalDataSource & Offline-Deterministic Governed Backfill E2E: RBAC single-writer, zero Bybit substitution, whole-partition boundary gate, conflict preservation, idempotency, and PIT invariance', { timeout: 420_000 }, async () => {
  env.reset({ quiet: true });
  const {
    ALPHAPILOT_SOURCE_ID,
    buildAlphaPilotBoundaryProjection,
    buildAlphaPilotHistoricalSourceRegistration,
    consumeHistoricalSeriesWithBackfill,
  } = await import('../../research-pipeline/v3-rsi/alphapilot-catalog.mjs');

  const apBackups = mkdtempSync(join(tmpdir(), 'monday-v3-apilot-e2e-backups-'));
  const apTmpStage = mkdtempSync(join(tmpdir(), 'monday-v3-apilot-e2e-stage-'));
  const apEnv = environment(`monday-foundry-v3-apilot-e2e-${process.pid}`, 3490, { backups: apBackups });

  try {
    // Generate synthetic offline 2026-07 & 2026-05 Parquet fixtures strictly in /tmp (zero live network!)
    // Note: 2026-05 ends 2026-06-01T00:00:00Z, 30 days clear of both Sep-Dec and the step-8 July 2026 fold boundary!
    const fixtureParquetPath = join(apTmpStage, 'synthetic_kline_1h_binance_2026-07.parquet');
    const fixtureMayParquetPath = join(apTmpStage, 'synthetic_kline_1h_binance_2026-05.parquet');
    const e2ePythonBin = process.env.ALPHAPILOT_PYTHON_BIN || process.env.PYTHON_BIN || 'python3';
    execFileSync(e2ePythonBin, [
      '-B', '-c',
      `
import datetime as dt, pyarrow as pa, pyarrow.parquet as pq
rows = [
    {"datetime": dt.datetime(2026, 7, 10, 0, 0, 0), "coin": "BTC", "open": 58600.0, "high": 58720.0, "low": 58400.0, "close": 58548.7, "volume": 1000.0, "trade_count": 500, "vwap": 58550.0, "taker_buy_volume": 480.0},
    {"datetime": dt.datetime(2026, 7, 10, 1, 0, 0), "coin": "BTC", "open": 58548.7, "high": 58800.0, "low": 58500.0, "close": 58741.7, "volume": 1200.0, "trade_count": 600, "vwap": 58680.0, "taker_buy_volume": 610.0},
    {"datetime": dt.datetime(2026, 7, 10, 2, 0, 0), "coin": "BTC", "open": 58741.7, "high": 58910.0, "low": 58650.0, "close": 58830.0, "volume": 950.0, "trade_count": 430, "vwap": 58795.0, "taker_buy_volume": 470.0},
    {"datetime": dt.datetime(2026, 7, 10, 3, 0, 0), "coin": "BTC", "open": 58830.0, "high": 58000.0, "low": 57900.0, "close": 58100.0, "volume": 800.0, "trade_count": 300, "vwap": 58100.0, "taker_buy_volume": 400.0},
]
may_rows = [
    {"datetime": dt.datetime(2026, 5, 10, 0, 0, 0), "coin": "BTC", "open": 67100.0, "high": 67250.0, "low": 67000.0, "close": 67180.0, "volume": 900.0, "trade_count": 410, "vwap": 67150.0, "taker_buy_volume": 450.0},
    {"datetime": dt.datetime(2026, 5, 10, 1, 0, 0), "coin": "BTC", "open": 67180.0, "high": 67320.0, "low": 67120.0, "close": 67290.0, "volume": 980.0, "trade_count": 440, "vwap": 67240.0, "taker_buy_volume": 500.0},
]
schema = pa.schema([
    ("datetime", pa.timestamp("us")), ("coin", pa.large_string()),
    ("open", pa.float64()), ("high", pa.float64()), ("low", pa.float64()), ("close", pa.float64()),
    ("volume", pa.float64()), ("trade_count", pa.int64()), ("vwap", pa.float64()), ("taker_buy_volume", pa.float64()),
])
pq.write_table(pa.Table.from_pylist(rows, schema=schema), ${JSON.stringify(fixtureParquetPath)})
pq.write_table(pa.Table.from_pylist(may_rows, schema=schema), ${JSON.stringify(fixtureMayParquetPath)})
`,
    ], { env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' } });

    apEnv.reset({ quiet: true });
    await apEnv.up({ quiet: true, solution: 'solution-v3/package' });

    const [opClient, resClient, evalClient, riskClient, mktClient, deployClient, opsClient] = await Promise.all([
      'operator',
      'research-agent',
      'independent-evaluator',
      'portfolio-risk-agent',
      'market-intelligence-agent',
      'strategy-deployment-agent',
      'trading-operations-agent',
    ].map(async (role) => unifiedClient({
      baseUrl: apEnv.base,
      token: await apEnv.token(role),
      organization: 'monday',
      ontology: 'MondayV3',
    })));

    const T_REG = '2026-12-26T03:10:00.000Z';
    const T_RCPT = '2026-12-26T03:20:00.000Z';
    const T_AFTER = '2026-12-26T03:30:00.000Z';
    const T_UPD = '2026-12-26T03:40:00.000Z';
    const T_DEP = '2026-12-26T03:50:00.000Z';

    // 1. Register ProtectedWindowBoundary + SEALED_HOLDOUT split (proves MAC zero-taint alongside restricted rows!)
    const boundaryPayload = buildAlphaPilotBoundaryProjection({
      restrictedRefIds: ['gov:split:apilot-e2e-sealed'],
    });
    await evalClient.apply('RegisterProtectedWindowBoundary', boundaryPayload.actionInput);
    await resClient.apply('CreateStudy', {
      studyId: 'gov:study:apilot-e2e-holdout-anchor',
      title: 'AlphaPilot E2E Holdout Anchor Study',
      owner: 'research-agent',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'data_readiness',
      researchAllocationMode: 'manual',
      problem: 'Anchor sealed split to verify zero MAC taint in HistoricalDataSource actions and queries.',
      targetMetric: 'net_sharpe',
      targetThreshold: 1.0,
      datasetFamily: boundaryPayload.actionInput.datasetFamily,
      knownAt: T_REG,
    });
    await evalClient.apply('RegisterValidationSplit', {
      splitId: 'gov:split:apilot-e2e-sealed',
      title: 'AlphaPilot E2E Sealed Holdout Split',
      studyRef: 'gov:study:apilot-e2e-holdout-anchor',
      datasetFamily: boundaryPayload.actionInput.datasetFamily,
      role: 'sealed_holdout',
      frozen: true,
      rangeFrom: '2026-12-08T00:00:00.000Z',
      rangeTo: '2026-12-15T04:00:00.000Z',
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: ['SEALED_HOLDOUT'],
      knownAt: T_REG,
    });

    // 2. Single-writer RBAC: non-operator principals MUST receive 403 Forbidden on RegisterHistoricalDataSource!
    const regInput = buildAlphaPilotHistoricalSourceRegistration({
      createdAt: T_REG,
      knownAt: T_REG,
    });
    for (const [label, unauthorizedClient] of [
      ['research-agent', resClient],
      ['independent-evaluator', evalClient],
      ['portfolio-risk-agent', riskClient],
      ['market-intelligence-agent', mktClient],
    ]) {
      await assert.rejects(
        unauthorizedClient.apply('RegisterHistoricalDataSource', regInput),
        (err) => err.status === 403,
        `${label} must be rejected 403 on RegisterHistoricalDataSource`,
      );
    }
    // Reject registering Bybit under alphapilot (409 guard rejection)
    await assert.rejects(
      opClient.apply('RegisterHistoricalDataSource', {
        ...regInput,
        supportedVenues: ['binance', 'bybit'],
        excludedVenues: [],
      }),
      (err) => err.status === 409,
      'Must reject registering Bybit under AlphaPilot fail-closed (409)',
    );

    // Operator registers AlphaPilot cleanly (even while holding SEALED_HOLDOUT clearance -> zero MAC taint!)
    await opClient.apply('RegisterHistoricalDataSource', regInput);
    const createdObj = (await resClient.query({ type: 'HistoricalDataSource', where: { sourceId: ALPHAPILOT_SOURCE_ID } })).items[0];
    assert.equal(createdObj.revision, 1);

    // Idempotent re-registration -> 0 revision drift!
    await opClient.apply('RegisterHistoricalDataSource', regInput);
    const afterIdemReg = (await resClient.query({ type: 'HistoricalDataSource', where: { sourceId: ALPHAPILOT_SOURCE_ID } })).items[0];
    assert.equal(afterIdemReg.revision, 1);

    // P1-4: ALL 4 unauthorized reader roles MUST receive 403 on QueryHistoricalDataSources!
    for (const [deniedName, deniedClient] of [
      ['market-intelligence-agent', mktClient],
      ['trading-operations-agent', opsClient],
      ['portfolio-risk-agent', riskClient],
      ['strategy-deployment-agent', deployClient],
    ]) {
      await assert.rejects(
        deniedClient.call('QueryHistoricalDataSources', { asOf: T_REG, venue: 'binance' }),
        (err) => err.status === 403,
        `P1-4: ${deniedName} must receive 403 on QueryHistoricalDataSources`,
      );
    }

    const baselinePitQuery = await resClient.call('QueryHistoricalDataSources', {
      asOf: T_REG,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
    });
    assert.equal(baselinePitQuery.matchingCount, 1);
    const baselinePitRawJson = JSON.stringify(baselinePitQuery);

    // 3. Offline-deterministic real research consumer backfill (2026-07 synthetic fixture in /tmp)
    const authoritativeBars = [
      {
        timestampUtc: '2026-07-10T00:00:00.000Z',
        coin: 'BTC',
        open: 58600.0,
        high: 58720.0,
        low: 58400.0,
        close: 58500.0, // Intentional conflict vs 58548.7 -> must be preserved!
        volume: 1000.0,
        provenance: 'authoritative',
      },
    ];
    const fixtureMap = {
      'https://data.alphapilot.tech/kline/1h/binance/2026-07.parquet': fixtureParquetPath,
    };

    const bfRun1 = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2026-07-10T00:00:00.000Z',
      rangeEndUtc: '2026-07-10T05:00:00.000Z',
      asOf: T_REG,
      authoritativeRows: authoritativeBars,
      stagingDir: join(apTmpStage, 'run'),
      simulatedGap: true,
      localFixtureUriMap: fixtureMap,
      offlineOnly: true,
      useDiskPartitionCache: true,
      recordedAt: T_RCPT,
    });
    assert.equal(bfRun1.ok, true);
    assert.equal(bfRun1.simulatedGap, true);
    assert.equal(bfRun1.httpRequestsSent, 1);
    assert.equal(bfRun1.filledSlotCount, 2); // 01:00 and 02:00 filled; 03:00 quarantined anomaly; 04:00 missing -> remainingGaps=[03:00..05:00]
    assert.equal(bfRun1.conflictCount, 1);
    assert.equal(bfRun1.preservedAuthoritativeCount, 1);
    assert.equal(bfRun1.mergedRows[0].close, 58500.0, 'Authoritative value must NEVER be overwritten');
    assert.deepEqual(bfRun1.remainingGaps, [{ startUtc: '2026-07-10T03:00:00.000Z', endUtc: '2026-07-10T05:00:00.000Z', missingSlots: 2 }]);
    assert.equal(bfRun1.ontologySourceRevisionAfter, 2);
    assert.equal(bfRun1.ontologyCatalogReadback.backfillReceiptCount, 1);

    // Unauthorized role (portfolio-risk-agent) attempting RecordHistoricalBackfillReceipt -> 403!
    await assert.rejects(
      riskClient.apply('RecordHistoricalBackfillReceipt', {
        ...bfRun1.ontologyReceiptInputs[0],
        recordedAt: T_RCPT,
      }),
      (err) => err.status === 403,
    );

    // 4. Idempotent re-run: 0 HTTP requests, identical stagedOutputSha256, 0 ontology revision drift (revision stays 2)!
    const bfRun2 = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2026-07-10T00:00:00.000Z',
      rangeEndUtc: '2026-07-10T05:00:00.000Z',
      asOf: T_AFTER,
      authoritativeRows: authoritativeBars,
      stagingDir: join(apTmpStage, 'run'),
      simulatedGap: true,
      localFixtureUriMap: fixtureMap,
      offlineOnly: true,
      useDiskPartitionCache: true,
      recordedAt: T_RCPT,
    });
    assert.equal(bfRun2.ok, true);
    assert.equal(bfRun2.httpRequestsSent, 0);
    assert.equal(bfRun2.stagedOutputSha256, bfRun1.stagedOutputSha256);
    assert.equal(bfRun2.ontologySourceRevisionAfter, 2, 'Idempotent backfill re-run must cause 0 ontology revision drift');

    // 5. Unsupported venue (`bybit`) & protected/purge-adjacent partitions (`2026-08`, `2026-09`, `2026-12`) -> fail closed with 0 HTTP requests!
    const bybitRes = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'bybit',
      symbol: 'BTCUSDT',
      granularity: '1h',
      rangeStartUtc: '2026-07-10T00:00:00.000Z',
      rangeEndUtc: '2026-07-10T04:00:00.000Z',
      asOf: T_AFTER,
      stagingDir: join(apTmpStage, 'bybit'),
      offlineOnly: true,
    });
    assert.equal(bybitRes.ok, false);
    assert.equal(bybitRes.errorCode, 'unsupported_venue_no_cross_market_substitution');
    assert.equal(bybitRes.crossMarketSubstitutionAllowed, false);
    assert.equal(bybitRes.httpRequestsSent, 0);

    for (const [sIso, eIso] of [
      ['2026-08-15T00:00:00.000Z', '2026-08-15T04:00:00.000Z'],
      ['2026-09-15T00:00:00.000Z', '2026-09-15T04:00:00.000Z'],
      ['2026-12-10T00:00:00.000Z', '2026-12-10T04:00:00.000Z'],
    ]) {
      const blockedRes = await consumeHistoricalSeriesWithBackfill({
        researchClient: resClient,
        venue: 'binance',
        symbol: 'BTCUSDT',
        granularity: '1h',
        rangeStartUtc: sIso,
        rangeEndUtc: eIso,
        asOf: T_AFTER,
        stagingDir: join(apTmpStage, 'blocked'),
        offlineOnly: true,
      });
      assert.equal(blockedRes.ok, false);
      assert.equal(blockedRes.httpRequestsSent, 0);
    }

    // 6. PIT `asOf` time-travel at T_REG remains bit-for-bit identical for BOTH research-agent and operator!
    const pitCheckRes = await resClient.call('QueryHistoricalDataSources', {
      asOf: T_REG,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
    });
    const pitCheckOp = await opClient.call('QueryHistoricalDataSources', {
      asOf: T_REG,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
    });
    assert.equal(JSON.stringify(pitCheckRes), baselinePitRawJson);
    assert.equal(JSON.stringify(pitCheckOp), baselinePitRawJson);

    // 7. P1-1 & P1-2 Live Docker Regressions: Forged receipts -> 409, Conflicting replay (mutated count or recordedAt) -> 409 (NEVER 500/200)!
    const baseRcpt = { ...bfRun1.ontologyReceiptInputs[0], recordedAt: T_RCPT };
    for (const [forgedLabel, forgedRcpt] of [
      ['forged-dec-uri', { ...baseRcpt, receiptId: 'gov:bf-rcpt:forged-dec-uri', sourceUri: 'https://data.alphapilot.tech/kline/1h/binance/2026-12.parquet' }],
      ['fake-monthly-on-yearly', { ...baseRcpt, receiptId: 'gov:bf-rcpt:fake-monthly-on-yearly', seriesPath: 'kline/1d/binance', granularity: '1d', partitionPeriod: '2026-07', sourceUri: 'https://data.alphapilot.tech/kline/1d/binance/2026-07.parquet' }],
      ['backdated-2020-and-dec-gaps', { ...baseRcpt, receiptId: 'gov:bf-rcpt:backdated-2020', recordedAt: '2020-01-01T00:00:00.000Z', remainingGapsJson: JSON.stringify([{ startUtc: '2026-12-08T00:00:00.000Z', endUtc: '2026-12-15T00:00:00.000Z', missingSlots: 168 }]) }],
      ['replay-mutated-filled-count', { ...baseRcpt, filledSlotCount: 99 }],
      ['replay-mutated-recorded-at', { ...baseRcpt, recordedAt: T_AFTER }],
    ]) {
      await assert.rejects(
        resClient.apply('RecordHistoricalBackfillReceipt', forgedRcpt),
        (err) => err.status === 409,
        `P1-1/P1-2 Live E2E: ${forgedLabel} must fail closed with HTTP 409`,
      );
    }

    // 8. P0-2 Live Docker Regression: Multiple ProtectedWindowBoundary projections unioned BEFORE any HTTP download!
    const { buildProtectedWindowBoundaryPayload } = await import('../../research-pipeline/v3-rsi/protected-window-boundary.mjs');
    const secondJulyBoundary = buildProtectedWindowBoundaryPayload({
      boundaryId: 'gov:boundary:zzz-july-2026-fold',
      title: 'Second Active ProtectedWindowBoundary Protecting July 2026 Fold',
      datasetFamily: boundaryPayload.actionInput.datasetFamily,
      boundaryAuthorityProducer: 'independent-evaluator',
      boundaryGeneratedAt: new Date(Date.now() - 30_000).toISOString(),
      boundaryExpiresAt: new Date(Date.now() + 30 * 86_400_000).toISOString(),
      protectedWindows: [{
        windowId: 'gov:split:july-2026-fold-val',
        role: 'validation',
        rangeFrom: '2026-07-01T00:00:00.000Z',
        rangeTo: '2026-08-01T00:00:00.000Z',
        purgeGapSeconds: 86400,
      }],
    });
    await evalClient.apply('RegisterProtectedWindowBoundary', secondJulyBoundary.actionInput);
    const multiBoundaryStage = join(apTmpStage, 'multi-boundary-zero-http');
    const multiBlockedRes = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2026-07-10T00:00:00.000Z',
      rangeEndUtc: '2026-07-10T05:00:00.000Z',
      asOf: T_AFTER,
      authoritativeRows: authoritativeBars,
      stagingDir: multiBoundaryStage,
      simulatedGap: true,
      localFixtureUriMap: fixtureMap,
      offlineOnly: true,
      useDiskPartitionCache: false,
      recordedAt: T_AFTER,
    });
    assert.equal(multiBlockedRes.ok, false, 'P0-2 Live E2E: Second boundary protecting 2026-07 must block backfill');
    assert.equal(multiBlockedRes.errorCode, 'partition_overlaps_protected_window');
    assert.equal(multiBlockedRes.httpRequestsSent, 0, 'P0-2 Live E2E: Multi-boundary block MUST send 0 HTTP requests');

    // 9. P0-1 Live Docker Regression: Backdated knownAt rejected 409; honest T_UPD refresh & T_DEP deprecation preserve historical asOf=T_REG bit-for-bit!
    const H2 = '2'.repeat(64);
    await assert.rejects(
      opClient.apply('RegisterHistoricalDataSource', { ...regInput, indexSha256: H2, knownAt: '2026-12-26T02:00:00.000Z' }),
      (err) => err.status === 409,
      'P0-1 Subcase 1: Backdated knownAt must be rejected 409',
    );
    await opClient.apply('RegisterHistoricalDataSource', {
      ...regInput,
      indexSha256: H2,
      changelogRevision: '2026-12-26-r2',
      knownAt: T_UPD,
    });
    const pitAtRegAfterUpd = await resClient.call('QueryHistoricalDataSources', {
      asOf: T_REG,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
    });
    // Note: protectedBoundarySummary reflects current active wall-clock union (now +1 July window), while PIT catalog fields (indexSha256, status, knownAt, backfillReceiptCount) remain strictly at T_REG!
    assert.equal(pitAtRegAfterUpd.matchingCount, 1, 'P0-1 Subcase 2: Source must NOT retroactively vanish at asOf=T_REG after T_UPD refresh');
    assert.equal(pitAtRegAfterUpd.sources[0].indexSha256, regInput.indexSha256, 'P0-1 Subcase 2: asOf=T_REG must retain H1');
    assert.equal(pitAtRegAfterUpd.sources[0].status, 'active');

    const pitAtUpd = await resClient.call('QueryHistoricalDataSources', {
      asOf: T_UPD,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
    });
    assert.equal(pitAtUpd.matchingCount, 1);
    assert.equal(pitAtUpd.sources[0].indexSha256, H2, 'P0-1 Subcase 2: asOf=T_UPD must return H2');
    const pitAtUpdRawBeforeRound2 = JSON.stringify(pitAtUpd);

    // 9b. P1-R2-2 Live Docker Regression: After routine catalog refresh (H1 -> H2 at T_UPD, HEAD active),
    //     calling consumeHistoricalSeriesWithBackfill at historical asOf=T_AFTER (T_REG < T_AFTER < T_UPD)
    //     downloads & records receipt with indexSha256 === H1 cleanly (HTTP 200), while forged H_fake rejects 409!
    const fixtureMapWithMay = {
      ...fixtureMap,
      'https://data.alphapilot.tech/kline/1h/binance/2026-05.parquet': fixtureMayParquetPath,
    };
    const T_HIST_BF_REC = '2026-12-26T03:42:00.000Z';
    const histAsOfBf = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2026-05-10T00:00:00.000Z',
      rangeEndUtc: '2026-05-10T02:00:00.000Z',
      asOf: T_AFTER, // T_REG (03:10Z) < T_AFTER (03:30Z) < T_UPD (03:40Z) -> resolves H1!
      authoritativeRows: [],
      stagingDir: join(apTmpStage, 'hist-asof-h1'),
      simulatedGap: false,
      localFixtureUriMap: fixtureMapWithMay,
      offlineOnly: true,
      useDiskPartitionCache: true,
      recordedAt: T_HIST_BF_REC,
    });
    assert.equal(histAsOfBf.ok, true, `P1-R2-2 Live E2E: Historical-asOf backfill after daily refresh MUST succeed (got ${histAsOfBf.errorCode})`);
    assert.equal(histAsOfBf.httpRequestsSent, 1);
    assert.equal(histAsOfBf.filledSlotCount, 2);
    assert.equal(histAsOfBf.ontologyReceiptInputs[0].indexSha256, regInput.indexSha256, 'P1-R2-2 Live E2E: Receipt must record verified historical H1');
    await assert.rejects(
      resClient.apply('RecordHistoricalBackfillReceipt', {
        ...histAsOfBf.ontologyReceiptInputs[0],
        receiptId: 'gov:bf-rcpt:forged-h-fake',
        indexSha256: '9'.repeat(64),
        recordedAt: '2026-12-26T03:42:30.000Z',
      }),
      (err) => err.status === 409,
      'P1-R2-2 Live E2E: Unknown/forged indexSha256 must fail closed with HTTP 409',
    );

    // 9c. P2-R2-1 Live Docker Regression: Direct receipt with symbol='BTCUSDT' is returned identically by symbol='BTC' and symbol='BTCUSDT'!
    const directSymRecAt = '2026-12-26T03:43:00.000Z';
    const directSymRcpt = {
      ...histAsOfBf.ontologyReceiptInputs[0],
      receiptId: 'gov:bf-rcpt:direct-btcusdt-e2e',
      symbol: 'BTCUSDT',
      recordedAt: directSymRecAt,
    };
    await resClient.apply('RecordHistoricalBackfillReceipt', directSymRcpt);
    const revAfterDirectSym = (await resClient.query({ type: 'HistoricalDataSource', where: { sourceId: ALPHAPILOT_SOURCE_ID } })).items[0].revision;
    // Exact replay with canonical 'BTC' causes 0 revision bump!
    await resClient.apply('RecordHistoricalBackfillReceipt', { ...directSymRcpt, symbol: 'BTC' });
    assert.equal(
      (await resClient.query({ type: 'HistoricalDataSource', where: { sourceId: ALPHAPILOT_SOURCE_ID } })).items[0].revision,
      revAfterDirectSym,
      'P2-R2-1 Live E2E: Replay across BTCUSDT and BTC must be a 0-revision-bump no-op',
    );
    const qDirectByBtc = await resClient.call('QueryHistoricalDataSources', {
      asOf: '2026-12-26T03:44:00.000Z',
      venue: 'binance',
      symbol: 'BTC',
      granularity: '1h',
      includeBackfillReceipts: true,
    });
    const qDirectByBtcusdt = await resClient.call('QueryHistoricalDataSources', {
      asOf: '2026-12-26T03:44:00.000Z',
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      includeBackfillReceipts: true,
    });
    assert.equal(qDirectByBtc.sources[0].backfillReceiptCount, 3);
    assert.deepEqual(
      qDirectByBtc.sources[0].backfillReceipts,
      qDirectByBtcusdt.sources[0].backfillReceipts,
      'P2-R2-1 Live E2E: Querying symbol=BTC vs symbol=BTCUSDT must return identical receipts',
    );

    // 9d. P1-R2-1 Live Docker Regression: Quarantine at T_QUAR -> calling consumeHistoricalSeriesWithBackfill at historical asOf=T_UPD
    //     fails closed BEFORE spawning Python (`httpRequestsSent === 0`, 0 files written), while PIT QueryHistoricalDataSources(asOf=T_UPD) remains bit-for-bit invariant!
    const T_QUAR = '2026-12-26T03:46:00.000Z';
    const H_QUAR = '3'.repeat(64);
    await opClient.apply('RegisterHistoricalDataSource', {
      ...regInput,
      indexSha256: H_QUAR,
      changelogRevision: '2026-12-26-r3-quarantined',
      status: 'quarantined',
      knownAt: T_QUAR,
    });
    const quarStageDir = join(apTmpStage, 'quarantined-zero-http-stage');
    const quarBlockedRes = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2026-05-10T00:00:00.000Z',
      rangeEndUtc: '2026-05-10T02:00:00.000Z',
      asOf: T_UPD, // Historical asOf=T_UPD where PIT status WAS 'active'!
      authoritativeRows: [],
      stagingDir: quarStageDir,
      simulatedGap: false,
      localFixtureUriMap: fixtureMapWithMay,
      offlineOnly: true,
      useDiskPartitionCache: false,
      recordedAt: '2026-12-26T03:47:00.000Z',
    });
    assert.equal(quarBlockedRes.ok, false, 'P1-R2-1 Live E2E: Wall-clock quarantined HEAD must block historical-asOf backfill');
    assert.equal(quarBlockedRes.errorCode, 'inactive_or_quarantined_historical_data_source');
    assert.equal(quarBlockedRes.httpRequestsSent, 0, 'P1-R2-1 Live E2E: Wall-clock quarantine kill-switch MUST send 0 HTTP requests');
    assert.equal(quarBlockedRes.rawFileWritten, false);
    assert.equal(existsSync(quarStageDir), false, 'P1-R2-1 Live E2E: Zero staging files/directories may be written when quarantined');
    const pitAtUpdAfterQuar = await resClient.call('QueryHistoricalDataSources', {
      asOf: T_UPD,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
    });
    assert.equal(
      JSON.stringify(pitAtUpdAfterQuar),
      pitAtUpdRawBeforeRound2,
      'P1-R2-1 Live E2E: QueryHistoricalDataSources(asOf=T_UPD) raw JSON must remain 100% bit-for-bit invariant after T_QUAR quarantine',
    );

    // Re-activate at T_REACT -> verify quarantined snapshot H_QUAR still rejects 409!
    const T_REACT = '2026-12-26T03:48:00.000Z';
    const H4 = '4'.repeat(64);
    await opClient.apply('RegisterHistoricalDataSource', {
      ...regInput,
      indexSha256: H4,
      changelogRevision: '2026-12-26-r4-reactivated',
      status: 'active',
      knownAt: T_REACT,
    });
    await assert.rejects(
      resClient.apply('RecordHistoricalBackfillReceipt', {
        ...histAsOfBf.ontologyReceiptInputs[0],
        receiptId: 'gov:bf-rcpt:quarantined-snapshot-rejected',
        indexSha256: H_QUAR,
        changelogRevision: '2026-12-26-r3-quarantined',
        recordedAt: '2026-12-26T03:49:00.000Z',
      }),
      (err) => err.status === 409,
      'P1-R2-2 Live E2E: Quarantined historical snapshot digest H_QUAR must reject 409 even after later reactivation',
    );

    // 9e. Round-3 Fix #3 Live Docker Regressions: Non-downgradeable 24h (86,400s) purge floor across catalog registration, consumer pre-flight, & receipt guard!
    await assert.rejects(
      opClient.apply('RegisterHistoricalDataSource', {
        ...regInput,
        indexSha256: '5'.repeat(64),
        changelogRevision: '2026-12-26-r5-bad-min-purge',
        partitioningSpecJson: JSON.stringify({
          ...JSON.parse(regInput.partitioningSpecJson),
          minPurgeGapSeconds: 3600,
        }),
        knownAt: '2026-12-26T03:49:10.000Z',
      }),
      (err) => err.status === 409,
      'Round-3 Fix #3 Live E2E: RegisterHistoricalDataSource with minPurgeGapSeconds < 86400 must fail closed (409)',
    );
    const lowCallerPurgeRes = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2026-05-10T00:00:00.000Z',
      rangeEndUtc: '2026-05-10T02:00:00.000Z',
      asOf: T_REACT,
      stagingDir: join(apTmpStage, 'low-caller-purge-zero-http'),
      purgeMarginSeconds: 3600,
      offlineOnly: true,
    });
    assert.equal(lowCallerPurgeRes.ok, false);
    assert.equal(lowCallerPurgeRes.errorCode, 'purge_margin_below_minimum_floor');
    assert.equal(lowCallerPurgeRes.httpRequestsSent, 0);

    // Register active ProtectedWindowBoundary with short purgeGapSeconds=0 starting 12h after 2026-03 end (2026-04-01T12:00:00Z):
    // BOTH Python pre-download gate (0 HTTP) AND MondayV3 CanRecordHistoricalBackfillReceipt (HTTP 409) MUST enforce >= 86,400s (24h) floor and reject 2026-03!
    const shortPurgeAprilBoundary = buildProtectedWindowBoundaryPayload({
      boundaryId: 'gov:boundary:zzz-april1-noon-short-purge',
      title: 'Short Purge Window 12h After March 2026 Partition End',
      datasetFamily: boundaryPayload.actionInput.datasetFamily,
      boundaryAuthorityProducer: 'independent-evaluator',
      boundaryGeneratedAt: new Date(Date.now() - 10_000).toISOString(),
      boundaryExpiresAt: new Date(Date.now() + 30 * 86_400_000).toISOString(),
      protectedWindows: [{
        windowId: 'gov:split:april1-noon-short-purge-0s',
        role: 'validation',
        rangeFrom: '2026-04-01T12:00:00.000Z',
        rangeTo: '2026-04-10T00:00:00.000Z',
        purgeGapSeconds: 0,
      }],
    });
    await evalClient.apply('RegisterProtectedWindowBoundary', shortPurgeAprilBoundary.actionInput);
    const shortWinStage = join(apTmpStage, 'short-window-2026-03-zero-http');
    const shortWinBlocked = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2026-03-10T00:00:00.000Z',
      rangeEndUtc: '2026-03-10T02:00:00.000Z',
      asOf: T_REACT,
      stagingDir: shortWinStage,
      offlineOnly: true,
      useDiskPartitionCache: false,
      recordedAt: '2026-12-26T03:49:20.000Z',
    });
    assert.equal(shortWinBlocked.ok, false, 'Round-3 Fix #3 Live E2E: Short boundary purgeGapSeconds=0 at +12h must still block 2026-03');
    assert.equal(shortWinBlocked.errorCode, 'partition_overlaps_protected_window');
    assert.equal(shortWinBlocked.httpRequestsSent, 0);
    await assert.rejects(
      resClient.apply('RecordHistoricalBackfillReceipt', {
        ...histAsOfBf.ontologyReceiptInputs[0],
        receiptId: 'gov:bf-rcpt:short-win-2026-03-blocked',
        indexSha256: H4,
        changelogRevision: '2026-12-26-r4-reactivated',
        partitionPeriod: '2026-03',
        partitionStartUtc: '2026-03-01T00:00:00.000Z',
        partitionEndUtc: '2026-04-01T00:00:00.000Z',
        gapStartUtc: '2026-03-10T00:00:00.000Z',
        gapEndUtc: '2026-03-10T02:00:00.000Z',
        sourceUri: 'https://data.alphapilot.tech/kline/1h/binance/2026-03.parquet',
        purgeGapSeconds: 86400,
        recordedAt: '2026-12-26T03:49:30.000Z',
      }),
      (err) => err.status === 409,
      'Round-3 Fix #3 Live E2E: CanRecordHistoricalBackfillReceipt must enforce 24h floor on short-purge boundary window (409)',
    );
    await assert.rejects(
      resClient.apply('RecordHistoricalBackfillReceipt', {
        ...histAsOfBf.ontologyReceiptInputs[0],
        receiptId: 'gov:bf-rcpt:downgraded-caller-purge-blocked',
        indexSha256: H4,
        changelogRevision: '2026-12-26-r4-reactivated',
        purgeGapSeconds: 3600,
        recordedAt: '2026-12-26T03:49:40.000Z',
      }),
      (err) => err.status === 409,
      'Round-3 Fix #3 Live E2E: CanRecordHistoricalBackfillReceipt must reject caller purgeGapSeconds < 86400 (409)',
    );

    // Subcase 3: Deprecate at T_DEP -> asOf=T_REG remains active, while asOf=T_DEP returns deprecated!
    await opClient.apply('RegisterHistoricalDataSource', {
      ...regInput,
      indexSha256: H2,
      changelogRevision: '2026-12-26-r2',
      status: 'deprecated',
      knownAt: T_DEP,
    });
    const pitAtRegAfterDep = await resClient.call('QueryHistoricalDataSources', {
      asOf: T_REG,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
    });
    assert.equal(pitAtRegAfterDep.matchingCount, 1, 'P0-1 Subcase 3: Future deprecation must NOT retroactively erase asOf=T_REG');
    assert.equal(pitAtRegAfterDep.sources[0].status, 'active');
    assert.equal(pitAtRegAfterDep.sources[0].indexSha256, regInput.indexSha256);

    const pitAtDep = await resClient.call('QueryHistoricalDataSources', {
      asOf: T_DEP,
      sourceId: ALPHAPILOT_SOURCE_ID,
    });
    assert.equal(pitAtDep.matchingCount, 1);
    assert.equal(pitAtDep.sources[0].status, 'deprecated', 'P0-1 Subcase 3: asOf=T_DEP must return deprecated');

    // 10. PR #157 Codex Review Threads 1..5 Live Isolated Docker Regressions
    // 10a. Thread 1 (`5061562842`): Engine-managed bi-temporal history (`0` catalogHistoryJson), >32 catalog updates (35 updates) + 36th quarantine + PIT asOf!
    const liveObjCheck = await resClient.query({
      type: 'HistoricalDataSource',
      where: { sourceId: ALPHAPILOT_SOURCE_ID },
      limit: 1,
    });
    assert.equal(
      liveObjCheck.items[0]?.properties?.catalogHistoryJson,
      undefined,
      'Thread 1 Live E2E: catalogHistoryJson must not exist on stored HistoricalDataSource (delegated to Foundry engine history)',
    );

    const base36Ms = Date.parse('2026-12-26T04:00:00.000Z');
    for (let i = 1; i <= 35; i += 1) {
      const tsIso = new Date(base36Ms + i * 1000).toISOString();
      const stepHash = (100 + i).toString(16).padStart(2, '0').repeat(32);
      await opClient.apply('RegisterHistoricalDataSource', {
        ...regInput,
        indexSha256: stepHash,
        changelogRevision: `2026-12-26-pr157-step-${i}`,
        status: 'active',
        knownAt: tsIso,
      });
    }
    const ts36QuarIso = new Date(base36Ms + 36 * 1000).toISOString();
    const hash36Quar = (136).toString(16).padStart(2, '0').repeat(32);
    await opClient.apply('RegisterHistoricalDataSource', {
      ...regInput,
      indexSha256: hash36Quar,
      changelogRevision: '2026-12-26-pr157-step-36-quarantined',
      status: 'quarantined',
      knownAt: ts36QuarIso,
    });

    // After 35 active updates + 36th quarantine, backfill consumer immediately fails closed with 0 HTTP!
    const post36QuarBlocked = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2026-05-10T00:00:00.000Z',
      rangeEndUtc: '2026-05-10T02:00:00.000Z',
      asOf: new Date(base36Ms + 35 * 1000).toISOString(),
      stagingDir: join(apTmpStage, 'post-36-quar-zero-http'),
      offlineOnly: true,
    });
    assert.equal(post36QuarBlocked.ok, false);
    assert.equal(post36QuarBlocked.errorCode, 'inactive_or_quarantined_historical_data_source');
    assert.equal(post36QuarBlocked.httpRequestsSent, 0);

    // PIT `asOf` queries across early (#1), mid (#18), post-32nd (#35), and #36 (`quarantined`) return exact engine-managed versions!
    for (const [stepIdx, expStatus] of [[1, 'active'], [18, 'active'], [35, 'active'], [36, 'quarantined']]) {
      const checkAsOf = new Date(base36Ms + stepIdx * 1000).toISOString();
      const expHash = (100 + stepIdx).toString(16).padStart(2, '0').repeat(32);
      const pitStepResp = await resClient.call('QueryHistoricalDataSources', {
        asOf: checkAsOf,
        sourceId: ALPHAPILOT_SOURCE_ID,
      });
      assert.equal(pitStepResp.matchingCount, 1, `Thread 1 Live E2E: PIT query at update #${stepIdx} must match`);
      assert.equal(pitStepResp.sources[0].indexSha256, expHash, `Thread 1 Live E2E: Exact historical indexSha256 at update #${stepIdx}`);
      assert.equal(pitStepResp.sources[0].status, expStatus, `Thread 1 Live E2E: Exact historical status at update #${stepIdx}`);
    }
    // Original T_REG snapshot STILL returns H1 & active even after 40+ total catalog revisions!
    const pitAtOriginalRegAfter36 = await resClient.call('QueryHistoricalDataSources', {
      asOf: T_REG,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
    });
    assert.equal(pitAtOriginalRegAfter36.matchingCount, 1);
    assert.equal(pitAtOriginalRegAfter36.sources[0].indexSha256, regInput.indexSha256);
    assert.equal(pitAtOriginalRegAfter36.sources[0].status, 'active');

    // Reactivate at step #37 (enriching exhaustive symbols on Binance/Hyperliquid for Threads 2, 3, 4, 5!)
    const ts37ActiveIso = new Date(base36Ms + 37 * 1000).toISOString();
    const hash37Active = (137).toString(16).padStart(2, '0').repeat(32);
    const enrichedSeriesForPr157 = JSON.parse(regInput.supportedSeriesJson).map((s) => {
      if (s.seriesPath === 'kline/1h/binance' || s.seriesPath === 'funding/1h/binance') {
        return { ...s, symbols: ['BTC', 'ETH', 'SOL', '1000PEPE', 'USDC', 'FDUSD'] };
      }
      if (s.seriesPath === 'kline/1d/binance') {
        return { ...s, symbols: ['BTC', 'ETH', 'SOL', '1000PEPE'] };
      }
      if (s.seriesPath === 'kline/1h/hyperliquid') {
        return { ...s, symbols: ['BTC', 'ETH', 'SOL', 'HYPE', 'FEUSD', 'USDC', 'USDE'] };
      }
      return s;
    });
    await opClient.apply('RegisterHistoricalDataSource', {
      ...regInput,
      indexSha256: hash37Active,
      changelogRevision: '2026-12-26-pr157-step-37-active',
      supportedSeriesJson: JSON.stringify(enrichedSeriesForPr157),
      status: 'active',
      knownAt: ts37ActiveIso,
    });

    // 10b. Thread 2 (`5061562846`) Live Docker E2E: Cross-month (2025-01..2025-02 1h) AND cross-year (2024..2025 1d yearly) unresolved gaps clip remainingGaps & commit cleanly!
    const dec2024Parquet = join(apTmpStage, 'kline_1h_2024-12.parquet');
    const jan2025Parquet = join(apTmpStage, 'kline_1h_2025-01.parquet');
    const feb2025Parquet = join(apTmpStage, 'kline_1h_2025-02.parquet');
    const yr2024Parquet = join(apTmpStage, 'kline_1d_2024.parquet');
    const yr2025Parquet = join(apTmpStage, 'kline_1d_2025.parquet');
    const jan2025FundingParquet = join(apTmpStage, 'funding_1h_2025-01.parquet');
    execFileSync(e2ePythonBin, [
      '-B', '-c',
      `
import datetime as dt, sys, pyarrow as pa, pyarrow.parquet as pq
k_schema = pa.schema([
    ("datetime", pa.timestamp("us")), ("coin", pa.large_string()),
    ("open", pa.float64()), ("high", pa.float64()), ("low", pa.float64()), ("close", pa.float64()),
    ("volume", pa.float64()), ("trade_count", pa.int64()), ("vwap", pa.float64()), ("taker_buy_volume", pa.float64()),
])
f_schema = pa.schema([
    ("datetime", pa.timestamp("us")), ("coin", pa.large_string()),
    ("funding_rate", pa.float64()), ("interval_hours", pa.int64()),
])
pq.write_table(pa.Table.from_pylist([
    {"datetime": dt.datetime(2024, 12, 31, 22, 0, 0), "coin": "BTC", "open": 93000.0, "high": 93200.0, "low": 92900.0, "close": 93100.0, "volume": 500.0, "trade_count": 200, "vwap": 93050.0, "taker_buy_volume": 250.0},
], schema=k_schema), sys.argv[1])
pq.write_table(pa.Table.from_pylist([
    {"datetime": dt.datetime(2025, 1, 1, 1, 0, 0), "coin": "BTC", "open": 93500.0, "high": 93700.0, "low": 93400.0, "close": 93600.0, "volume": 510.0, "trade_count": 210, "vwap": 93550.0, "taker_buy_volume": 260.0},
    {"datetime": dt.datetime(2025, 1, 31, 22, 0, 0), "coin": "BTC", "open": 102000.0, "high": 102500.0, "low": 101800.0, "close": 102200.0, "volume": 600.0, "trade_count": 240, "vwap": 102150.0, "taker_buy_volume": 300.0},
], schema=k_schema), sys.argv[2])
pq.write_table(pa.Table.from_pylist([
    {"datetime": dt.datetime(2025, 2, 1, 1, 0, 0), "coin": "BTC", "open": 101900.0, "high": 102100.0, "low": 101500.0, "close": 101800.0, "volume": 590.0, "trade_count": 230, "vwap": 101820.0, "taker_buy_volume": 290.0},
], schema=k_schema), sys.argv[3])
pq.write_table(pa.Table.from_pylist([
    {"datetime": dt.datetime(2024, 12, 29, 0, 0, 0), "coin": "BTC", "open": 93000.0, "high": 94000.0, "low": 92500.0, "close": 93500.0, "volume": 2000.0, "trade_count": 900, "vwap": 93400.0, "taker_buy_volume": 1000.0},
], schema=k_schema), sys.argv[4])
pq.write_table(pa.Table.from_pylist([
    {"datetime": dt.datetime(2025, 1, 2, 0, 0, 0), "coin": "BTC", "open": 94500.0, "high": 95500.0, "low": 94000.0, "close": 95100.0, "volume": 2100.0, "trade_count": 950, "vwap": 94900.0, "taker_buy_volume": 1050.0},
], schema=k_schema), sys.argv[5])
pq.write_table(pa.Table.from_pylist([
    {"datetime": dt.datetime(2025, 1, 10, 0, 0, 0), "coin": "BTC", "funding_rate": 0.0001, "interval_hours": 8},
    {"datetime": dt.datetime(2025, 1, 10, 8, 0, 0), "coin": "BTC", "funding_rate": 0.00012, "interval_hours": 8},
    {"datetime": dt.datetime(2025, 1, 10, 16, 0, 0), "coin": "BTC", "funding_rate": 0.00009, "interval_hours": 8},
], schema=f_schema), sys.argv[6])
`,
      dec2024Parquet, jan2025Parquet, feb2025Parquet, yr2024Parquet, yr2025Parquet, jan2025FundingParquet,
    ], { env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' } });

    const pr157Fixtures = {
      ...fixtureMapWithMay,
      'https://data.alphapilot.tech/kline/1h/binance/2024-12.parquet': dec2024Parquet,
      'https://data.alphapilot.tech/kline/1h/binance/2025-01.parquet': jan2025Parquet,
      'https://data.alphapilot.tech/kline/1h/binance/2025-02.parquet': feb2025Parquet,
      'https://data.alphapilot.tech/kline/1d/binance/2024.parquet': yr2024Parquet,
      'https://data.alphapilot.tech/kline/1d/binance/2025.parquet': yr2025Parquet,
      'https://data.alphapilot.tech/funding/1h/binance/2025-01.parquet': jan2025FundingParquet,
    };

    const crossMonthRes = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTC/USDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2025-01-31T22:00:00.000Z',
      rangeEndUtc: '2025-02-01T02:00:00.000Z',
      asOf: ts37ActiveIso,
      authoritativeRows: [
        { timestampUtc: '2025-01-31T22:00:00.000Z', coin: 'BTC', open: 102000, high: 102500, low: 101800, close: 102200, volume: 600 },
        { timestampUtc: '2025-02-01T01:00:00.000Z', coin: 'BTC', open: 101900, high: 102100, low: 101500, close: 101800, volume: 590 },
      ],
      stagingDir: join(apTmpStage, 'thread2-cross-month'),
      localFixtureUriMap: pr157Fixtures,
      offlineOnly: true,
      recordedAt: new Date(base36Ms + 38 * 1000).toISOString(),
    });
    assert.equal(crossMonthRes.ok, true, 'Thread 2 Live E2E: Cross-month unresolved gap receipts must commit cleanly (HTTP 200)');
    assert.equal(crossMonthRes.recordedReceiptIds.length, 2);

    const crossYear1dRes = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTC-USDT-PERP',
      granularity: '1d',
      seriesKind: 'kline',
      rangeStartUtc: '2024-12-29T00:00:00.000Z',
      rangeEndUtc: '2025-01-03T00:00:00.000Z',
      asOf: ts37ActiveIso,
      authoritativeRows: [
        { timestampUtc: '2024-12-29T00:00:00.000Z', coin: 'BTC', open: 93000, high: 94000, low: 92500, close: 93500, volume: 2000 },
        { timestampUtc: '2025-01-02T00:00:00.000Z', coin: 'BTC', open: 94500, high: 95500, low: 94000, close: 95100, volume: 2100 },
      ],
      stagingDir: join(apTmpStage, 'thread2-cross-year-1d'),
      localFixtureUriMap: pr157Fixtures,
      offlineOnly: true,
      recordedAt: new Date(base36Ms + 39 * 1000).toISOString(),
    });
    assert.equal(crossYear1dRes.ok, true, 'Thread 2 Live E2E: Cross-year 1d yearly unresolved gap receipts must commit cleanly (HTTP 200)');
    assert.equal(crossYear1dRes.recordedReceiptIds.length, 2);

    // 10c. Thread 3 (`5061562852`) Live Docker E2E: Partial-success 2-partition retry + lost-response retry (omitted recordedAt!) + 409 conflict!
    let liveFlakyApplyCalls = 0;
    const flakyLiveResClient = {
      call: (...args) => resClient.call(...args),
      query: (...args) => resClient.query(...args),
      async apply(actName, actInput) {
        liveFlakyApplyCalls += 1;
        if (liveFlakyApplyCalls === 2) {
          throw new Error('Simulated live E2E drop after 1st partition receipt');
        }
        return resClient.apply(actName, actInput);
      },
    };
    await assert.rejects(
      consumeHistoricalSeriesWithBackfill({
        researchClient: flakyLiveResClient,
        venue: 'binance',
        symbol: 'BTCUSDT',
        granularity: '1h',
        seriesKind: 'kline',
        rangeStartUtc: '2024-12-31T22:00:00.000Z',
        rangeEndUtc: '2025-01-01T02:00:00.000Z',
        asOf: ts37ActiveIso,
        authoritativeRows: [
          { timestampUtc: '2024-12-31T22:00:00.000Z', coin: 'BTC', open: 93000, high: 93200, low: 92900, close: 93100, volume: 500 },
          { timestampUtc: '2025-01-01T01:00:00.000Z', coin: 'BTC', open: 93500, high: 93700, low: 93400, close: 93600, volume: 510 },
        ],
        stagingDir: join(apTmpStage, 'thread3-live-partial-1'),
        localFixtureUriMap: pr157Fixtures,
        offlineOnly: true,
        // Intentionally omit `recordedAt`!
      }),
      /Simulated live E2E drop/,
    );
    await new Promise((r) => setTimeout(r, 25));
    const retryPartialLiveOk = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2024-12-31T22:00:00.000Z',
      rangeEndUtc: '2025-01-01T02:00:00.000Z',
      asOf: ts37ActiveIso,
      authoritativeRows: [
        { timestampUtc: '2024-12-31T22:00:00.000Z', coin: 'BTC', open: 93000, high: 93200, low: 92900, close: 93100, volume: 500 },
        { timestampUtc: '2025-01-01T01:00:00.000Z', coin: 'BTC', open: 93500, high: 93700, low: 93400, close: 93600, volume: 510 },
      ],
      stagingDir: join(apTmpStage, 'thread3-live-partial-2'),
      localFixtureUriMap: pr157Fixtures,
      offlineOnly: true,
    });
    assert.equal(retryPartialLiveOk.ok, true, 'Thread 3(b) Live E2E: Partial-success retry without recordedAt must commit remaining partition');
    const revAfterPartialLive = retryPartialLiveOk.ontologySourceRevisionAfter;

    await new Promise((r) => setTimeout(r, 25));
    const lostResponseLiveOk = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2024-12-31T22:00:00.000Z',
      rangeEndUtc: '2025-01-01T02:00:00.000Z',
      asOf: ts37ActiveIso,
      authoritativeRows: [
        { timestampUtc: '2024-12-31T22:00:00.000Z', coin: 'BTC', open: 93000, high: 93200, low: 92900, close: 93100, volume: 500 },
        { timestampUtc: '2025-01-01T01:00:00.000Z', coin: 'BTC', open: 93500, high: 93700, low: 93400, close: 93600, volume: 510 },
      ],
      stagingDir: join(apTmpStage, 'thread3-live-lost-resp'),
      localFixtureUriMap: pr157Fixtures,
      offlineOnly: true,
    });
    assert.equal(lostResponseLiveOk.ok, true, 'Thread 3(a) Live E2E: Lost-response retry without recordedAt must succeed');
    assert.equal(lostResponseLiveOk.ontologySourceRevisionAfter, revAfterPartialLive, 'Thread 3(a) Live E2E: 0 revision drift on retry');

    await assert.rejects(
      resClient.apply('RecordHistoricalBackfillReceipt', {
        ...lostResponseLiveOk.ontologyReceiptInputs[0],
        filledSlotCount: 999,
        recordedAt: new Date().toISOString(),
      }),
      (err) => err.status === 409,
      'Thread 3(c) Live E2E: Conflicting payload on existing receiptId must fail closed (409)',
    );

    // 10d. Thread 4 (`5061562855`) Live Docker E2E: Explicit quote mismatches rejected with 0 HTTP / 409!
    for (const [badVenue, badSym] of [
      ['binance', 'BTC/USDC'],
      ['binance', 'BTC-USDC-PERP'],
      ['binance', 'BTCUSDC'],
      ['hyperliquid', 'BTC/USDT'],
      ['hyperliquid', 'BTCUSDT'],
      ['hyperliquid', 'BTC-USDT-PERP'],
    ]) {
      const misRes = await consumeHistoricalSeriesWithBackfill({
        researchClient: resClient,
        venue: badVenue,
        symbol: badSym,
        granularity: '1h',
        seriesKind: 'kline',
        rangeStartUtc: '2025-01-10T00:00:00.000Z',
        rangeEndUtc: '2025-01-10T02:00:00.000Z',
        asOf: ts37ActiveIso,
        stagingDir: join(apTmpStage, 'thread4-never-created'),
        offlineOnly: true,
      });
      assert.equal(misRes.ok, false, `Thread 4 Live E2E: ${badVenue} + ${badSym} must fail closed`);
      assert.equal(misRes.errorCode, 'symbol_quote_mismatch');
      assert.equal(misRes.httpRequestsSent, 0);
    }
    await assert.rejects(
      resClient.apply('RecordHistoricalBackfillReceipt', {
        ...lostResponseLiveOk.ontologyReceiptInputs[0],
        receiptId: 'gov:bf-rcpt:thread4-bad-quote-direct',
        symbol: 'BTC/USDC',
        recordedAt: new Date().toISOString(),
      }),
      (err) => err.status === 409,
      'Thread 4 Live E2E: Direct receipt with BTC/USDC on Binance USDT series must reject 409',
    );
    const hlFeusdOk = await resClient.call('QueryHistoricalDataSources', {
      asOf: ts37ActiveIso,
      venue: 'hyperliquid',
      symbol: 'FEUSD',
      granularity: '1h',
      seriesKind: 'kline',
    });
    assert.equal(hlFeusdOk.matchingCount, 1, 'Thread 4 Live E2E: Verbatim FEUSD coin on Hyperliquid USDC series must match');

    // 10e. Thread 5 (`5061562857`) Live Docker E2E: seriesKind scoping on returned backfillReceipts & backfillReceiptCount!
    const fundingLiveRes = await consumeHistoricalSeriesWithBackfill({
      researchClient: resClient,
      venue: 'binance',
      symbol: 'BTC/USDT',
      granularity: '1h',
      seriesKind: 'funding',
      rangeStartUtc: '2025-01-10T00:00:00.000Z',
      rangeEndUtc: '2025-01-11T00:00:00.000Z',
      asOf: ts37ActiveIso,
      authoritativeRows: [
        { timestampUtc: '2025-01-10T00:00:00.000Z', coin: 'BTC', funding_rate: 0.0001, interval_hours: 8 },
        { timestampUtc: '2025-01-10T16:00:00.000Z', coin: 'BTC', funding_rate: 0.00009, interval_hours: 8 },
      ],
      stagingDir: join(apTmpStage, 'thread5-funding-live'),
      localFixtureUriMap: pr157Fixtures,
      offlineOnly: true,
    });
    assert.equal(fundingLiveRes.ok, true);
    const finalReadAsOf = new Date(Date.now() + 5000).toISOString();
    const liveFundingOnly = await resClient.call('QueryHistoricalDataSources', {
      asOf: finalReadAsOf,
      venue: 'binance',
      symbol: 'BTC',
      granularity: '1h',
      seriesKind: 'funding',
      includeBackfillReceipts: true,
    });
    const liveKlineOnly = await resClient.call('QueryHistoricalDataSources', {
      asOf: finalReadAsOf,
      venue: 'binance',
      symbol: 'BTC',
      granularity: '1h',
      seriesKind: 'kline',
      includeBackfillReceipts: true,
    });
    const liveAll1h = await resClient.call('QueryHistoricalDataSources', {
      asOf: finalReadAsOf,
      venue: 'binance',
      symbol: 'BTC',
      granularity: '1h',
      includeBackfillReceipts: true,
    });
    assert.equal(liveFundingOnly.sources[0].backfillReceiptCount, 1, 'Thread 5 Live E2E: seriesKind=funding must return ONLY funding receipt');
    assert.deepEqual(liveFundingOnly.sources[0].backfillReceipts.map((r) => r.seriesPath), ['funding/1h/binance']);
    assert.ok(liveKlineOnly.sources[0].backfillReceipts.every((r) => r.seriesPath === 'kline/1h/binance'), 'Thread 5 Live E2E: seriesKind=kline must return ONLY kline receipts');
    assert.equal(
      liveAll1h.sources[0].backfillReceiptCount,
      liveFundingOnly.sources[0].backfillReceiptCount + liveKlineOnly.sources[0].backfillReceiptCount,
      'Thread 5 Live E2E: Unscoped 1h receipts must equal sum of kline/1h + funding/1h receipts',
    );
  } finally {
    apEnv.reset({ quiet: true });
    rmSync(apBackups, { recursive: true, force: true });
    rmSync(apTmpStage, { recursive: true, force: true });
  }
});

test('MondayV3 P3 R28 Automated Factor Factory: Offline-deterministic Isolated Docker E2E contract proof, hard no-auto-promotion, budget exhaustion, monotonic N_cumulative, PIT asOf, next-step consumer, MAC zero-taint, and official mainline->P3 upgrade restrictedFunctions RBAC enforcement', { timeout: 900_000 }, async () => {
  env.reset({ quiet: true });
  const {
    runIsolatedP3FactorFactoryContractProof,
    runOfficialMainlineToP3UpgradeRbacProof,
  } = await import('../../research-pipeline/v3-rsi/p3-r28-factor-factory-driver.mjs');

  // Boot a dedicated solo throwaway stack so at most ONE Compose stack runs at a time inside Docker Desktop's 4096 MiB VM.
  const p3Backups = mkdtempSync(join(tmpdir(), 'monday-v3-p3-e2e-backups-'));
  const p3Env = environment('monday-foundry-v3-p3-e2e', 3493, { backups: p3Backups });
  try {
    p3Env.reset({ quiet: true });
    await p3Env.up({ quiet: true, solution: 'solution-v3/package' });

    // 1. Execute official pre-P3 baseline -> current P3+ (3.20.3) in-place Apollo upgrade + stale grant revocation + HTTP 403/200 RBAC & immutable-audit quarantine proofs
    const upgradeProof = await runOfficialMainlineToP3UpgradeRbacProof({
      env: p3Env,
      project: p3Env.project,
      port: p3Env.port,
      preferGitArchive: false,
    });
    assert.equal(upgradeProof.schema, 'monday.v3.p3_mainline_to_p3_upgrade_rbac_proof.v1');
    assert.equal(upgradeProof.preUpgradeQueryFactorFactoryStatusAbsentVerified, true);
    assert.equal(upgradeProof.upgradedOntologyVersion, '3.20.3');
    assert.notEqual(upgradeProof.baselineDefinitionDigest, upgradeProof.upgradedDefinitionDigest);
    assert.equal(upgradeProof.dbWipedDuringUpgrade, false);
    assert.equal(upgradeProof.upgradeAction, 'upgrade-activated');
    assert.equal(upgradeProof.revokedStalePreUpgradeGrantsCount, 17);
    assert.equal(upgradeProof.installerActiveRbacProbes403Verified, '42/42');
    assert.deepEqual(upgradeProof.liveHttpChecks.unauthorizedQueryFactorFactoryStatusHttpStatuses, {
      'trading-operations-agent': 403,
      'market-intelligence-agent': 403,
      'portfolio-risk-agent': 403,
      'strategy-deployment-agent': 403,
    });
    assert.equal(upgradeProof.liveHttpChecks.independentEvaluatorDirectCanRecordFactorFactoryRunHttpStatus, 403);
    assert.equal(upgradeProof.liveHttpChecks.researchAgentDirectCanReviewFactorCandidateAdmissionHttpStatus, 403);
    assert.equal(upgradeProof.liveHttpChecks.authorizedQueryFactorFactoryStatusRawJsonBitForBitParity, true);
    assert.equal(upgradeProof.preUpgradeNbaShockRecordSurvivedUpgrade, true);
    assert.equal(upgradeProof.preUpgradeAlphaPilotSourceSurvivedUpgrade, true);
    assert.equal(upgradeProof.sameSubjectCrossOntologySentinels.beforeEqualsAfterUpgradeByteForByte, true);
    assert.equal(upgradeProof.sameSubjectCrossOntologySentinels.beforeEqualsAfterIdempotentRerunByteForByte, true);
    assert.equal(upgradeProof.preflightAndFailureRecoveryProofs.pos4DryRunAndPrepareOnlyWithAdminEnvVarZeroMutationsVerified, true);
    assert.equal(upgradeProof.preflightAndFailureRecoveryProofs.neg1FreshInstallAndUpgradePreflightRejectsBeforeActivationVerified, true);
    assert.equal(upgradeProof.preflightAndFailureRecoveryProofs.neg2InjectedRoleReconciliationFailureSafeRollbackToBaselineVerified, true);
    assert.equal(upgradeProof.preflightAndFailureRecoveryProofs.neg3InjectedRbacVerificationFailureAutomaticRollbackToBaselineVerified, true);
    assert.deepEqual(upgradeProof.preflightAndFailureRecoveryProofs.attemptScopedCasAndZeroResidualSharedStateProofs, {
      historicalJobsAndAuditReceiptsPreservedOnUpgradeRollbackVerified: true,
      historicalJobsAndAuditReceiptsPreservedOnFreshQuarantineVerified: true,
      sameOntologyPreExistingWorkflowsAndAuditReceiptsPreservedRowByRowVerified: true,
      postAutomateFailureDisablesAttemptRulesPreservesImmutableAuditAndReportsIncompleteRecoveryVerified: true,
      immutabilityTriggersContinuouslyEnabledVerified: true,
      missingRecoveryIdentityRefusesAllWritesZeroRowsAlteredVerified: true,
      concurrentSuccessorReleaseCasConflictRefusesAllWritesOnUpgradeVerified: true,
      concurrentSuccessorReleaseCasConflictRefusesAllWritesOnFreshQuarantineVerified: true,
      zeroResidualNewlyInsertedSecurityMembershipsAndOrgMembersOnUpgradeRollbackVerified: true,
      zeroResidualNewlyInsertedSecurityMembershipsAndOrgMembersOnFreshQuarantineVerified: true,
      defaultFreshInstallBrandNewOrgQuarantineVerified: true,
      authorizedT0ExecuteFunctionGrantPreservedOnFreshQuarantineVerified: true,
    });

    // 2. Execute isolated P3 R28 Automated Factor Factory contract proof on the same solo throwaway stack (MondayV3 ontology)
    const [opTok, resTok, evalTok, opsTok, mktTok, riskTok, depTok] = await Promise.all([
      p3Env.token('operator'),
      p3Env.token('research-agent'),
      p3Env.token('independent-evaluator'),
      p3Env.token('trading-operations-agent'),
      p3Env.token('market-intelligence-agent'),
      p3Env.token('portfolio-risk-agent'),
      p3Env.token('strategy-deployment-agent'),
    ]);
    const mk = (token) => unifiedClient({
      baseUrl: p3Env.base,
      token,
      organization: 'monday',
      ontology: 'MondayV3',
    });
    const proof = await runIsolatedP3FactorFactoryContractProof({
      operator: mk(opTok),
      research: mk(resTok),
      evaluator: mk(evalTok),
      tradingOps: mk(opsTok),
      marketIntel: mk(mktTok),
      portfolioRisk: mk(riskTok),
      strategyDeploy: mk(depTok),
    });
    assert.equal(proof.schema, 'monday.v3.p3_factor_factory_e2e_contract_proof.v1');
    assert.equal(proof.isSyntheticContractFixture, true);
    assert.equal(proof.factoryRunCount, 2);
    assert.equal(proof.latestCumulativeTrialsDenominator, 35);
    assert.equal(proof.autoPromotedCount, 0);
    assert.equal(proof.allGovernanceAndNegativeChecksPassed, true);
  } finally {
    p3Env.reset({ quiet: true });
    rmSync(p3Backups, { recursive: true, force: true });
  }
});
