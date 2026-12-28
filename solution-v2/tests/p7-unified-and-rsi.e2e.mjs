// V2 P7 end-to-end against real @mdn-foundry/engine@0.20.2:
// 1. Live `ZeroFitEvidenceExists` guard on `AuthorizeComputeLease` (fail-closed without zero-fit evidence, passes with zero-fit evidence).
// 2. Live `LearningDirective`, idempotent `seed-rsi-directives.mjs` (2026-12-06 VIP0 10s / 1-3m taker directives),
//    least-privilege RBAC (`research-agent` cannot supersede), and `PlanAddressesActiveDirectives` guard on `SubmitResearchPlan`.
// 3. Live `install-unified-foundry.mjs` against real HTTP Gateway (`install_solution_package`, Automate rule provisioning,
//    idempotent second run, and `--verify-only` readback & RLS namespace isolation verification).
// 4. Live `aliyun` fixture discovery -> Postgres `inventory` -> `postgres_readonly` Data Connections/Pipelines -> Foundry
//    proving `bybit-100usd-paper-tokyo` syncs with relations while `eigos-tokyo-mvp` and ALL public/private IPs & AccessKeyIds never enter Postgres or Foundry.
//
// Runs on its own throwaway Compose project (`monday-foundry-v2-p7-e2e`) and dedicated port (`3391`),
// never touching monday-foundry-local (3310), monday-foundry-v2 (3312), or any other e2e test.
import assert from 'node:assert/strict';
import { holdTestSlot } from '../../scripts/test-slot.mjs';
import { AUTOMATE_RULES } from '../automate/rules.mjs';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { environment, ISSUER, TENANT } from '../../scripts/environment.mjs';
import { installUnifiedFoundry, parseInstallArgs } from '../../scripts/install-unified-foundry.mjs';
import { parseSeedDirectivesArgs, RSI_DIRECTIVES_2026_12_06, seedRsiDirectives } from '../../scripts/seed-rsi-directives.mjs';
import { discoverAndSync } from '../integrations/discover.mjs';
import { unifiedClient } from '../integrations/foundry-target.mjs';
import { assertNoIpAddresses, assertNoSecrets } from '../integrations/redact.mjs';

holdTestSlot();
const backups = mkdtempSync(join(tmpdir(), 'monday-v2-p7-backups-'));
const env = environment('monday-foundry-v2-p7-e2e', 3391, { backups });

const SHA_1 = '1'.repeat(64);
const SHA_2 = '2'.repeat(64);
const SHA_CODE = 'a'.repeat(64);
const AT = '2026-12-07T06:00:00.000Z';

const psqlSuper = (database, query) => execFileSync('docker', [
  'exec', env.inspect('postgres').Id,
  'psql', '-U', 'postgres', '-d', database, '-v', 'ON_ERROR_STOP=1', '-qAtX', '-c', query,
], { encoding: 'utf8' }).trim();

let operator, research, evaluator, infra;

before(async () => {
  env.reset({ quiet: true });
  await env.up({ quiet: true, solution: 'solution-v2/package' });
  [operator, research, evaluator, infra] = await Promise.all([
    'operator', 'research-agent', 'independent-evaluator', 'infrastructure-agent',
  ].map(name => env.client(name)));
}, { timeout: 420_000 });

after(() => {
  env.reset({ quiet: true });
  rmSync(backups, { recursive: true, force: true });
});

test('live Foundry enforces ZeroFitEvidenceExists on AuthorizeComputeLease (rejects missing/non-zero-fit, passes with zero-fit baseline)', { timeout: 180_000 }, async () => {
  await infra.apply('RegisterBudget', {
    budgetId: 'budget-p7-1', title: 'P7 Sandbox Budget', scope: 'research', owner: 'operator',
    currency: 'USD', period: '2026-Q4', limit: 250,
  });
  await research.apply('CreateStudy', {
    studyId: 'study-p7-zf', title: 'P7 Zero-Fit Gated Study', problem: 'Verify zero-fit baseline requirement before compute leases',
    owner: 'research-agent', budgetRef: 'budget-p7-1',
  });
  await research.apply('StartStudyPlanning', { study: { type: 'Study', id: 'study-p7-zf' } });
  await research.apply('RequestComputeLease', {
    leaseId: 'lease-p7-zf', title: 'P7 Colab Lease', requestId: 'req-p7-zf-1',
    study: { type: 'Study', id: 'study-p7-zf' }, budget: { type: 'Budget', id: 'budget-p7-1' }, poolRef: 'colab:acct-test:consumer:T4',
  });

  // 1. Fails closed with 0 evidence on Study (409).
  await assert.rejects(
    operator.apply('AuthorizeComputeLease', { lease: { type: 'ComputeLease', id: 'lease-p7-zf' } }),
    err => err.status === 409 && /zero-fit/i.test(err.message),
    'AuthorizeComputeLease must fail closed without zero-fit baseline Evidence',
  );

  // 2. Ordinary non-zero-fit evidence is STILL rejected (409).
  await research.apply('RecordResearchEvidence', {
    evidenceId: 'ev-p7-ordinary', title: 'Ordinary exploratory note', study: { type: 'Study', id: 'study-p7-zf' },
    kind: 'backtest', source: 'local:draft', digest: SHA_1,
  });
  await assert.rejects(
    operator.apply('AuthorizeComputeLease', { lease: { type: 'ComputeLease', id: 'lease-p7-zf' } }),
    err => err.status === 409 && /zero-fit/i.test(err.message),
    'Ordinary non-zero-fit evidence must NOT satisfy ZeroFitEvidenceExists',
  );

  // 3. Recording verified zero-fit baseline evidence unlocks AuthorizeComputeLease!
  await research.apply('RecordResearchEvidence', {
    evidenceId: 'ev-p7-zerofit', title: 'Zero-fit pre-compute baseline', study: { type: 'Study', id: 'study-p7-zf' },
    kind: 'zero_fit_baseline', source: 'local:zero-fit-precheck', digest: SHA_2,
  });
  await operator.apply('AuthorizeComputeLease', { lease: { type: 'ComputeLease', id: 'lease-p7-zf' } });
  const lease = (await operator.query({ type: 'ComputeLease', where: { leaseId: 'lease-p7-zf' } })).items[0];
  assert.equal(lease.properties.state, 'Authorized');
});

test('RSI admission uses live MondayV2 approval and an externally authorized compute lease', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'monday-v2-admission-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const config = join(dir, 'config.json');
  const baseline = join(dir, 'baseline.json');
  const bytes = '{"n_trades":2,"mean_bps":-1}';
  const study = { type: 'Study', id: 'study:rsi-admission-e2e' };
  const plan = { type: 'ResearchPlanVersion', id: 'plan:rsi-admission-e2e:v1' };
  const budgetId = 'budget-admission-e2e';
  const datasetRef = 'dataset-admission-e2e';
  const snapshotId = 'dataset-version-admission-e2e';
  const reportId = 'report-admission-e2e';
  const evidenceId = 'evidence-admission-e2e';
  const researchFile = join(dir, 'research-token');
  const infraFile = join(dir, 'infra-token');
  writeFileSync(researchFile, await env.token('research-agent'), { mode: 0o600 });
  writeFileSync(infraFile, await env.token('infrastructure-agent'), { mode: 0o600 });
  writeFileSync(config, JSON.stringify({
    study_id: 'rsi-admission-e2e', dataset: { sha256: SHA_1 },
    governance: { dataset_version_id: snapshotId, zero_fit_evidence_id: evidenceId },
  }));
  writeFileSync(baseline, bytes);
  const gate = (...args) => JSON.parse(execFileSync(process.execPath, ['research-pipeline/foundry_pre_run_gate.mjs', ...args], {
    encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'],
    env: { ...process.env, FOUNDRY_URL: env.base, FOUNDRY_ORG: 'monday', FOUNDRY_ONTOLOGY: 'MondayV2',
      FOUNDRY_RESEARCH_TOKEN_FILE: researchFile, FOUNDRY_INFRA_TOKEN_FILE: infraFile, MONDAY_COLAB_BUDGET_ID: budgetId },
  }));
  const scoped = token => unifiedClient({ baseUrl: env.base, token, organization: 'monday', ontology: 'MondayV2' });
  const scopedOperator = scoped(await env.token('operator'));
  const scopedResearch = scoped(readFileSync(researchFile, 'utf8'));
  const scopedInfra = scoped(readFileSync(infraFile, 'utf8'));
  await scopedInfra.apply('RegisterBudget', {
    budgetId, title: 'Admission test budget', scope: 'research', owner: 'operator', currency: 'CU', period: 'test', limit: 50,
  });
  await scopedOperator.apply('RegisterDataset', { datasetId: datasetRef, title: 'Admission dataset' });
  await scopedOperator.apply('RegisterDatasetVersion', {
    snapshotId, title: 'Admission dataset version', datasetRef, asOf: AT, version: '1', hash: SHA_1,
  });
  assert.equal(gate('propose', config).planVersionId, plan.id);
  await scopedResearch.apply('RegisterBacktestReport', {
    reportId, title: 'Zero-fit baseline', version: '1', datasetVersionRef: snapshotId, method: 'zero_fit', markings: [],
  });
  await scopedResearch.apply('RecordResearchEvidence', {
    evidenceId, title: 'Zero-fit baseline', study, kind: 'zero_fit_pre_compute_baseline', source: 'local:baseline',
    digest: createHash('sha256').update(bytes).digest('hex'), reportRef: reportId,
  });
  assert.throws(() => gate('request', config, baseline), /Independent approval required/);
  await scopedOperator.apply('ApproveResearchPlan', { study, plan, approver: 'operator' });
  const leaseId = gate('request', config, baseline).leaseId;
  assert.throws(() => gate('acquire', config, dir, baseline, leaseId), /unexpired authorized lease/);
  await scopedOperator.apply('AuthorizeComputeLease', { lease: { type: 'ComputeLease', id: leaseId } });
  const receipt = gate('acquire', config, dir, baseline, leaseId);
  assert.equal(receipt.planVersionId, plan.id);
  assert.equal((await scopedInfra.query({ type: 'ComputeLease', where: { leaseId } })).items[0].properties.state, 'Allocating');
  assert.equal(JSON.parse(readFileSync(join(dir, 'foundry_gate_receipt.json'))).leaseId, leaseId);
  assert.equal(gate('release', join(dir, 'foundry_gate_receipt.json'), '', '1').status, 'failed_closed');
});

test('live Foundry enforces seed:rsi-directives idempotency, RBAC, and PlanAddressesActiveDirectives on SubmitResearchPlan', { timeout: 180_000 }, async () => {
  await research.apply('CreateStudy', {
    studyId: 'study-p7-plan', title: 'P7 Plan Directive Compliance Study', problem: 'Test passive maker quoting on 15m horizon',
    owner: 'research-agent',
  });
  await research.apply('StartStudyPlanning', { study: { type: 'Study', id: 'study-p7-plan' } });

  // 1. Idempotent RSI directive seeding: first run creates 2, second run creates 0 & reports 2 existing.
  const seedOpts = parseSeedDirectivesArgs(['--env-project', env.project, '--port', String(env.port)]);
  const firstSeed = await seedRsiDirectives(seedOpts, { getClient: () => env.client('operator') });
  assert.equal(firstSeed.created.length, 2);
  assert.equal(firstSeed.existing.length, 0);
  const secondSeed = await seedRsiDirectives(seedOpts, { getClient: () => env.client('operator') });
  assert.equal(secondSeed.created.length, 0);
  assert.equal(secondSeed.existing.length, 2);

  const directiveIds = RSI_DIRECTIVES_2026_12_06.map(d => d.directiveId);

  // 2. RBAC: research-agent CANNOT supersede/archive an active LearningDirective (403).
  await assert.rejects(
    research.apply('SupersedeLearningDirective', {
      directive: { type: 'LearningDirective', id: directiveIds[0] },
      status: 'archived',
    }),
    err => err.status === 403,
    'research-agent must not supersede or archive LearningDirectives',
  );

  // 3. SubmitResearchPlan FAILS CLOSED (409) when omitting directives, omitting one directive, or omitting rationale!
  await assert.rejects(
    research.apply('SubmitResearchPlan', {
      study: { type: 'Study', id: 'study-p7-plan' }, planVersionId: 'plan-p7-bad-1',
      title: 'Uncompliant Plan 1', version: '1.0.0', proposedBy: 'research-agent', codeDigest: SHA_CODE,
    }),
    err => err.status === 409 && /LearningDirective/i.test(err.message),
  );
  await assert.rejects(
    research.apply('SubmitResearchPlan', {
      study: { type: 'Study', id: 'study-p7-plan' }, planVersionId: 'plan-p7-bad-2',
      title: 'Uncompliant Plan 2', version: '1.0.0', proposedBy: 'research-agent', codeDigest: SHA_CODE,
      addressedDirectiveRefs: [directiveIds[0]],
      directiveComplianceRationale: 'Missed second directive',
    }),
    err => err.status === 409 && /LearningDirective/i.test(err.message),
  );
  await assert.rejects(
    research.apply('SubmitResearchPlan', {
      study: { type: 'Study', id: 'study-p7-plan' }, planVersionId: 'plan-p7-bad-3',
      title: 'Uncompliant Plan 3', version: '1.0.0', proposedBy: 'research-agent', codeDigest: SHA_CODE,
      addressedDirectiveRefs: directiveIds,
    }),
    err => err.status === 409 && /LearningDirective/i.test(err.message),
  );

  // 4. SubmitResearchPlan SUCCEEDS when ALL active directives are addressed with non-empty rationale!
  await research.apply('SubmitResearchPlan', {
    study: { type: 'Study', id: 'study-p7-plan' }, planVersionId: 'plan-p7-ok-1',
    title: 'Compliant Passive Maker Plan v1', version: '1.0.0', proposedBy: 'research-agent', codeDigest: SHA_CODE,
    addressedDirectiveRefs: directiveIds,
    directiveComplianceRationale: 'Uses 15m maker-only limit orders with queue-fill modeling; zero VIP0 10s or 1m-3m taker execution.',
  });
  const linked = await research.linked({ type: 'ResearchPlanVersion', id: 'plan-p7-ok-1' }, 'addressedDirectives', 'LearningDirective');
  assert.deepEqual(linked.map(item => item.ref.id).sort(), [...directiveIds].sort());

  // 5. #1 Live RBAC/Markings Isolation: independent-evaluator records a LearningDirective citing a SEALED_HOLDOUT Finding.
  //    - Stripping markings (`markings: []`) MUST be rejected (409).
  //    - Omitting markings derives and stamps `['SEALED_HOLDOUT']` automatically.
  //    - research-agent (markings: []) MUST NOT be able to read that sealed LearningDirective.
  //    - PlanAddressesActiveDirectives MUST NOT block or leak the sealed directive when research-agent submits a plan!
  await operator.apply('MigrateV1LedgerObject', {
    objectType: 'Finding',
    objectId: 'finding:p7-sealed-1',
    properties: {
      findingId: 'finding:p7-sealed-1',
      title: 'Sealed Holdout Finding',
      studyRef: 'study-p7-plan',
      verdict: 'refutes',
      statement: 'Holdout Sharpe was -0.82 on Nov 2026',
      markings: ['SEALED_HOLDOUT'],
    },
  });
  await assert.rejects(
    evaluator.apply('RecordLearningDirective', {
      directiveId: 'directive:p7-sealed-stripped',
      title: 'Attempted Unmarked Sealed Directive',
      scope: 'crypto_perps',
      summary: 'Restated sealed holdout metric -0.82',
      falsifiedClaim: 'Positive holdout edge',
      findingRefs: ['finding:p7-sealed-1'],
      markings: [],
    }),
    err => err.status === 409,
    'Stripping SEALED_HOLDOUT marking from directive citing sealed Finding must be rejected',
  );
  await evaluator.apply('RecordLearningDirective', {
    directiveId: 'directive:p7-sealed-derived',
    title: 'Sealed Holdout Derived Directive',
    scope: 'crypto_perps',
    summary: 'Restated sealed holdout metric -0.82 must remain hidden from research-agent',
    falsifiedClaim: 'Positive holdout edge',
    findingRefs: ['finding:p7-sealed-1'],
  });
  const evalView = (await evaluator.query({ type: 'LearningDirective', where: { directiveId: 'directive:p7-sealed-derived' } })).items;
  assert.equal(evalView.length, 1, 'independent-evaluator can read SEALED_HOLDOUT LearningDirective');
  assert.deepEqual(evalView[0].properties.markings, ['SEALED_HOLDOUT']);

  const researchAllDirectives = (await research.query({ type: 'LearningDirective', limit: 100 })).items;
  assert.ok(
    !researchAllDirectives.some(d => d.ref.id === 'directive:p7-sealed-derived'),
    'research-agent MUST NOT see SEALED_HOLDOUT LearningDirective in queries',
  );
  const researchDirectLookup = (await research.query({ type: 'LearningDirective', where: { directiveId: 'directive:p7-sealed-derived' } })).items;
  assert.equal(researchDirectLookup.length, 0, 'research-agent direct lookup of SEALED_HOLDOUT directive returns 0 items');

  // Create a fresh Planning study and confirm research-agent CAN submit a plan addressing ONLY unmarked directives
  // without seeing or being blocked by `directive:p7-sealed-derived`!
  await research.apply('CreateStudy', {
    studyId: 'study-p7-plan-2', title: 'P7 Plan Isolation Study', problem: 'Confirm research-agent submits plan cleanly while sealed directive exists',
    owner: 'research-agent',
  });
  await research.apply('StartStudyPlanning', { study: { type: 'Study', id: 'study-p7-plan-2' } });
  await research.apply('SubmitResearchPlan', {
    study: { type: 'Study', id: 'study-p7-plan-2' }, planVersionId: 'plan-p7-isolated-1',
    title: 'Plan Addressing Visible Unmarked Directives Only', version: '1.0.0', proposedBy: 'research-agent', codeDigest: SHA_CODE,
    addressedDirectiveRefs: directiveIds,
    directiveComplianceRationale: 'Addresses all visible active directives with 15m passive maker quoting.',
  });

  // R2-M18 (Bell-LaPadula MAC taint verification in real Foundry):
  // `operator` holds `SEALED_HOLDOUT` and CAN read `directive:p7-sealed-derived`, yet `ApproveResearchPlan`
  // MUST NOT read sealed directives (`where: { status: 'active', markings: [] }`) — otherwise Foundry's engine
  // rejects unmarked Study/ResearchPlanVersion edits with `403 Output must retain input security markings`.
  // Verify that `operator` approves `plan-p7-isolated-1` cleanly while `directive:p7-sealed-derived` stays sealed!
  await operator.apply('ApproveResearchPlan', {
    study: { type: 'Study', id: 'study-p7-plan-2' },
    plan: { type: 'ResearchPlanVersion', id: 'plan-p7-isolated-1' },
    approver: 'operator',
  });
  const approvedStudy = (await operator.query({ type: 'Study', where: { studyId: 'study-p7-plan-2' } })).items[0];
  assert.equal(approvedStudy.properties.state, 'Executing');

  // 6. independent-evaluator can archive a directive cleanly via SupersedeLearningDirective.
  await evaluator.apply('SupersedeLearningDirective', {
    directive: { type: 'LearningDirective', id: directiveIds[1] },
    status: 'archived',
    reason: 'Archived after evaluation verification in P7 E2E',
  });
  const archived = (await evaluator.query({ type: 'LearningDirective', where: { directiveId: directiveIds[1] } })).items[0];
  assert.equal(archived.properties.status, 'archived');
});

test('live Aliyun fixture discovery syncs bybit-100usd-paper-tokyo to Foundry while excluding eigos-tokyo-mvp and redacting all IPs/AccessKeyIds', { timeout: 240_000 }, async () => {
  const aliyunFixture = {
    at: AT,
    aliyun: {
      regions: ['ap-northeast-1'],
      responses: {
        version: { stdout: '3.5.1\n' },
        'sts GetCallerIdentity --region ap-northeast-1': {
          json: { AccountId: '1234567890123456', Arn: 'acs:ram::1234567890123456:user/ops@aliyun.example' },
        },
        'ecs DescribeInstances --RegionId ap-northeast-1 --InstanceName bybit-100usd-paper-tokyo --PageSize 50': {
          json: {
            Instances: {
              Instance: [
                {
                  InstanceId: 'i-bp1eigostokyo999',
                  InstanceName: 'eigos-tokyo-mvp',
                  RegionId: 'ap-northeast-1',
                  ZoneId: 'ap-northeast-1a',
                  Status: 'Running',
                  InstanceType: 'ecs.c6.xlarge',
                  Cpu: 4,
                  Memory: 8192,
                  PublicIpAddress: { IpAddress: ['47.91.77.77'] },
                  VpcAttributes: { PrivateIpAddress: { IpAddress: ['10.0.9.9'] } },
                },
                {
                  InstanceId: 'i-bp1bybitpaper001',
                  InstanceName: 'bybit-100usd-paper-tokyo',
                  RegionId: 'ap-northeast-1',
                  ZoneId: 'ap-northeast-1a',
                  Status: 'Running',
                  InstanceType: 'ecs.c6.large',
                  Cpu: 2,
                  Memory: 4096,
                  InstanceChargeType: 'PostPaid',
                  PublicIpAddress: { IpAddress: ['47.91.12.34'] },
                  EipAddress: { IpAddress: '8.210.5.9' },
                  VpcAttributes: { PrivateIpAddress: { IpAddress: ['172.16.0.8'] } },
                  NetworkInterfaces: {
                    NetworkInterface: [{
                      PrimaryIpAddress: '10.0.1.5',
                      Ipv6Sets: { Ipv6Set: [{ Ipv6Address: '2408:4321:180:1701:94c7:bc38:3bfa:0000' }] },
                    }],
                  },
                  Tags: {
                    Tag: [
                      { TagKey: 'role', TagValue: 'paper-trader' },
                      { TagKey: 'owner', TagValue: 'ops@aliyun.example' },
                      { TagKey: 'ak', TagValue: 'LTAI5tSecretKey123456' },
                    ],
                  },
                },
              ],
            },
          },
        },
      },
    },
  };

  const result = await discoverAndSync({
    env,
    providers: ['aliyun'],
    fixture: aliyunFixture,
    at: AT,
    operatorClient: operator,
    runnerClient: infra,
  });

  assert.equal(result.mode, 'discover-and-sync');
  assert.deepEqual(result.recorded.map(r => [r.provider, r.complete, r.unknownMarked]), [['aliyun', true, 0]]);
  assert.deepEqual(result.sync.related, ['aliyun']);

  const infraItems = (await operator.query({ type: 'InfrastructureResource', limit: 100 })).items;
  const instItems = (await operator.query({ type: 'ComputeInstance', limit: 100 })).items;
  const capItems = (await operator.query({ type: 'ResourceCapability', limit: 100 })).items;
  assert.equal(infraItems.length, 1);
  assert.equal(instItems.length, 1);
  assert.equal(infraItems[0].properties.title, 'bybit-100usd-paper-tokyo');
  assert.equal(instItems[0].properties.title, 'bybit-100usd-paper-tokyo');
  assert.equal(capItems.find(c => c.ref.id === 'aliyun:DiscoverCloudResources')?.properties.availabilityState, 'available');

  // Relations reconciled by RelateProviderResources.
  const scopeLinked = await operator.linked(infraItems[0].ref, 'scope', 'CloudScope');
  assert.deepEqual(scopeLinked.map(x => x.ref.id), ['aliyun:1234567890123456:ap-northeast-1']);
  const regionLinked = await operator.linked(infraItems[0].ref, 'region', 'CloudRegion');
  assert.deepEqual(regionLinked.map(x => x.ref.id), ['aliyun:ap-northeast-1a']);

  // Verify ZERO excluded instances, ZERO public/private IPv4/IPv6, ZERO AccessKeyIds, and ZERO emails in Foundry & Postgres!
  const foundryDump = JSON.stringify({ infraItems, instItems, capItems });
  const pgResourcesDump = psqlSuper('inventory', "SELECT coalesce(json_agg(row_to_json(r)), '[]'::json) FROM catalogue.resources r");
  const pgRunsDump = psqlSuper('inventory', "SELECT coalesce(json_agg(row_to_json(r)), '[]'::json) FROM catalogue.discovery_runs r");
  for (const [label, blob] of [['Foundry', foundryDump], ['catalogue.resources', pgResourcesDump], ['catalogue.discovery_runs', pgRunsDump]]) {
    for (const forbidden of [
      'eigos-tokyo-mvp', 'i-bp1eigostokyo999', '47.91.12.34', '47.91.77.77', '8.210.5.9',
      '172.16.0.8', '10.0.1.5', '10.0.9.9', '2408:4321:180:1701:94c7:bc38:3bfa:0000',
      'LTAI5tSecretKey123456', 'ops@aliyun.example',
    ]) {
      assert.ok(!blob.toLowerCase().includes(forbidden.toLowerCase()), `${label} must never contain ${forbidden}`);
    }
    assertNoSecrets(blob, label);
    assertNoIpAddresses(blob, label);
  }
});

test('live install-unified-foundry installs MondayV2 SolutionPackage into an isolated org/ontology namespace, provisions Automate rules, and verifies readback', { timeout: 240_000 }, async () => {
  // Inside this throwaway E2E Postgres ONLY, grant the unified-Foundry control-plane publication rights
  // on a fresh target ontology namespace (`MondayV2Unified`) so the real Gateway executes `install_solution_package`.
  const operatorOwner = digest([ISSUER, TENANT, 'operator']);
  psqlSuper('monday', `
    GRANT INSERT, UPDATE ON eigos_monday.ontology, eigos_monday.releases, eigos_monday.bundle_activation_receipts TO monday_runtime;
    INSERT INTO eigos_monday.resource_grants(subject, resource, permission) VALUES
      ('${operatorOwner}', 'MondayV2Unified', 'view_definition'),
      ('${operatorOwner}', 'MondayV2Unified', 'edit_definition'),
      ('${operatorOwner}', 'MondayV2Unified', 'manage_definition'),
      ('${operatorOwner}', 'MondayV2', 'manage_definition')
    ON CONFLICT DO NOTHING;
    INSERT INTO eigos_monday.resource_grants(subject, resource, permission)
      SELECT subject, replace(resource, 'MondayV2/', 'MondayV2Unified/'), permission
      FROM eigos_monday.resource_grants
      WHERE subject = '${operatorOwner}' AND resource LIKE 'MondayV2/%'
    ON CONFLICT DO NOTHING;
    UPDATE eigos_monday.security_epoch SET epoch = epoch + 1 WHERE singleton = true;
  `);

  const opToken = await env.token('operator');
  const installOpts = parseInstallArgs([
    '--foundry-url', env.base,
    '--org', 'monday-unified',
    '--ontology', 'MondayV2Unified',
    '--customer', 'monday-unified',
    '--token', opToken,
  ]);
  const getClient = async () => unifiedClient({
    baseUrl: env.base,
    token: opToken,
    organization: 'monday-unified',
    ontology: 'MondayV2Unified',
  });

  // 1. Fresh install into org:monday-unified / MondayV2Unified via native install_solution_package.
  const first = await installUnifiedFoundry(installOpts, { getClient });
  assert.equal(first.format, 'mdn-apollo-solution-release-v1');
  assert.equal(first.runtimeVendorTgzRequired, false);
  assert.equal(first.action, 'install');
  assert.equal(first.verification.ok, true, JSON.stringify(first.verification.checks));
  assert.equal(first.installation.owner, 'org:monday-unified');
  assert.equal(first.automate.workflowsSaved, AUTOMATE_RULES.length);
  assert.equal(first.automate.rulesSaved, AUTOMATE_RULES.length);

  // 2. Idempotent second run -> noop-already-installed and zero workflow/rule revisions bumped.
  const second = await installUnifiedFoundry(installOpts, { getClient });
  assert.equal(second.action, 'noop-already-installed');
  assert.equal(second.verification.ok, true, JSON.stringify(second.verification.checks));
  assert.equal(second.automate.workflowsSaved, 0);
  assert.equal(second.automate.rulesSaved, 0);
  assert.equal(second.automate.unchanged, AUTOMATE_RULES.length);

  // 3. Pure readback verification (--verify-only).
  const verified = await installUnifiedFoundry({ ...installOpts, verifyOnly: true }, { getClient });
  assert.equal(verified.action, 'verify-only');
  assert.equal(verified.verification.ok, true, JSON.stringify(verified.verification.checks));
});
