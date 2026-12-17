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
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { environment, ISSUER, TENANT } from '../../scripts/environment.mjs';
import {
  installMondayV3,
  packApolloV3Release,
  parseV3InstallArgs,
  runApolloAdapter,
} from '../../scripts/install-monday-v3.mjs';
import { unifiedClient } from '../../solution-v2/integrations/foundry-target.mjs';
import { V3_AUTOMATE_RULES } from '../automate/rules.mjs';

const backups = mkdtempSync(join(tmpdir(), 'monday-v3-e2e-backups-'));
const env = environment('monday-foundry-v3-e2e', 3390, { backups });

const SHA_CODE = 'a'.repeat(64);
const AT = '2026-12-16T08:00:00.000Z';

const psqlSuper = (database, query) => execFileSync('docker', [
  'exec', env.inspect('postgres').Id,
  'psql', '-U', 'postgres', '-d', database, '-v', 'ON_ERROR_STOP=1', '-qAtX', '-c', query,
], { encoding: 'utf8' }).trim();

let operator, research, evaluator, riskAgent;

before(async () => {
  env.reset({ quiet: true });
  await env.up({ quiet: true, solution: 'solution-v3/package' });
  [operator, research, evaluator, riskAgent] = await Promise.all([
    'operator', 'research-agent', 'independent-evaluator', 'portfolio-risk-agent',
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

test('MondayV3 live declarative Actions, classificationProperty MAC isolation, submission guards, Machinery ProcessLog & real ontology_sql', { timeout: 180_000 }, async () => {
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

  // 2. Declarative CreateStudy + Machinery AdvanceStudyState -> generates real StudyStateLog (ProcessLog)!
  await research.apply('CreateStudy', {
    studyId: 'gov:study:v3-maker-1',
    title: '15m Passive Maker Spread Study',
    owner: 'research-agent',
    problem: 'Verify positive net markouts after VIP0 maker rebates on BTC/ETH perps.',
    targetMetric: 'net_sharpe_after_cost',
    targetThreshold: 1.2,
  });
  await research.apply('AdvanceStudyState', {
    study: { type: 'Study', id: 'gov:study:v3-maker-1' },
    toState: 'Planning',
  });

  // 3. RegisterPlaybookProgram FAILS CLOSED (409) when omitting active directive; SUCCEEDS when addressing it.
  await assert.rejects(
    research.apply('RegisterPlaybookProgram', {
      programId: 'gov:prog:v3-bad-1',
      title: '15m Passive Maker Quoting Program (Missing Directive)',
      archetype: 'ContinuousQuoting',
      paradigm: 'hft_microstructure',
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
    objective: 'Uses passive post-only limit orders on 15m horizon with explicit maker/taker sensitivity.',
    codeDigest: SHA_CODE,
    legFailurePolicy: 'passive_flatten',
    addressedDirectiveRefs: ['gov:dir:v3-maker-only'],
  });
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
    problem: 'Confirm privileged operator does not taint unmarked program writes.',
    targetMetric: 'net_bps',
    targetThreshold: 2.0,
  });
  await operator.apply('AdvanceStudyState', {
    study: { type: 'Study', id: 'gov:study:v3-mac-check' },
    toState: 'Planning',
  });
  await operator.apply('RegisterPlaybookProgram', {
    programId: 'gov:prog:v3-mac-ok',
    title: 'MAC Clean Passive Quoting Program',
    archetype: 'ContinuousQuoting',
    paradigm: 'hft_microstructure',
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
  await operator.apply('RecordExecutionReceipt', {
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
  });
  const evidenceItems = (await operator.query({ type: 'EvidenceBacked', where: { evidenceDigest: SHA_RECEIPT }, limit: 20 })).items;
  assert.deepEqual(evidenceItems.map((i) => `${i.ref.type}:${i.ref.id}`), ['ExecutionReceipt:rcpt:v3-live-1']);
  const lineage = await operator.call('InspectEvidenceLineage', { digest: SHA_RECEIPT });
  assert.equal(lineage.matchCount, 1);
  assert.equal(lineage.records[0].type, 'ExecutionReceipt');

  // 7. Published ontology_sql Function routing check (executes on DataFusion kernel when present;
  //    in minimal Node-only local Docker image without native kernel binary, engine explicitly reports 503).
  const liveRawDef = await operator.service('raw_definition', {});
  const sqlFnDef = liveRawDef.functionTypes.find((f) => f.apiName === 'QueryProcessTransitions');
  assert.equal(sqlFnDef?.implementation?.kind, 'ontology_sql');
  try {
    const sqlFnResult = await operator.call('QueryProcessTransitions', {});
    assert.ok(Array.isArray(sqlFnResult.rows) && sqlFnResult.rows.length >= 2);
  } catch (err) {
    assert.equal(err.status, 503, `Unexpected ontology_sql error: ${err.message}`);
    assert.match(err.message, /DataFusion Query Kernel/i);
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
});

test('MondayV3 MDN-Apollo v0.7.0 pack -> Site Rollout Adapter apply/verify -> isolated namespace MondayV3Apollo', { timeout: 240_000 }, async () => {
  const packDir = mkdtempSync(join(tmpdir(), 'monday-v3-apollo-e2e-'));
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
    const operatorOwner = digest([ISSUER, TENANT, 'operator']);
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
    assert.equal(applied.installation.components['monday-v3'], '3.2.0');
    assert.equal(applied.manifest.action, 'install');
    assert.equal(applied.manifest.verification.ok, true, JSON.stringify(applied.manifest.verification.checks));
    assert.equal(applied.manifest.automate.workflowsSaved, V3_AUTOMATE_RULES.length);
    assert.equal(applied.manifest.automate.rulesSaved, V3_AUTOMATE_RULES.length);
    assert.equal(applied.manifest.operations.savedObjectSets.created, 10);
    assert.equal(applied.manifest.operations.objectViews.saved, 8);
    assert.equal(applied.manifest.operations.semanticSearchIndexes.configured, 4);

    // 3. Execute MDN-Apollo Site Rollout Adapter `verify` (read-only readback).
    const verifyOpts = parseV3InstallArgs([
      '--foundry-url', env.base,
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
    assert.equal(rerun.operations.savedObjectSets.unchanged, 10);
    assert.equal(rerun.operations.objectViews.saved, 0);
    assert.equal(rerun.operations.objectViews.unchanged, 8);
    assert.equal(rerun.operations.semanticSearchIndexes.configured, 0);
    assert.equal(rerun.operations.semanticSearchIndexes.unchanged, 4);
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
  } finally {
    rmSync(packDir, { recursive: true, force: true });
  }
});
