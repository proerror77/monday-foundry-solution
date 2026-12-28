// V2 P4 end-to-end: full V1 -> V2 lossless ledger migration, cryptographic parity verification,
// idempotent re-execution, marking isolation, and verified backup/restore rollback rehearsal.
// Uses two isolated throwaway Compose stacks (ports 3394 & 3393) and cleans them up completely;
// NEVER touches monday-foundry-local (3310) or monday-foundry-v2 (3312).
import assert from 'node:assert/strict';
import { holdTestSlot, localMac } from '../../scripts/test-slot.mjs';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { environment } from '../../scripts/environment.mjs';
import { evidence, importStudies } from '../../scripts/import-studies.mjs';
import { collectAndSyncDomains } from '../integrations/domain-sync.mjs';
import {
  applyV1Migration, diffMigrationPlan, exportV1Ledger, planV1ToV2Migration,
  rehearseBackupRollback, verifyV1ExportIntegrity, verifyV1ToV2Migration,
} from '../migrations/v1.mjs';
import { DOMAIN_SOURCE_DOMAINS } from '../resources/domains.mjs';
import { makeCompleteDomainsFixture } from './fixtures/domains-fixture.mjs';

holdTestSlot();
const backups = mkdtempSync(join(tmpdir(), 'monday-v2-p4-mig-backups-'));
const v1Env = environment('monday-foundry-v1-p4-mig-e2e', 3394, { backups });
const v2Env = environment('monday-foundry-v2-p4-mig-e2e', 3393, { backups });

const expectedStudyCount = evidence.studies.length + 1;
const expectedHoldoutClaimCount = evidence.studies.reduce((n, s) => n + (s.disputedClaims?.length ?? 0), 0) + 2;
const expectedMarketCount = new Set([evidence.market, ...(evidence.markets ?? [])].filter(Boolean).map(m => m.id)).size;

let v1Operator, v2Operator, v2Research, v2Evaluator, v2Data, v2StratOps, v2Portfolio, v2Risk, v2Trading;
let preCutoverBackup;
let v1Snapshot;
let migrationPlan;

before(async () => {
  v1Env.reset({ quiet: true });
  v2Env.reset({ quiet: true });
  const v1 = v1Env.up({ quiet: true, solution: 'solution' });
  if (localMac) await v1;
  await Promise.all([v1, v2Env.up({ quiet: true, solution: 'solution-v2/package' })]);
  v1Operator = await v1Env.client('operator');
  [v2Operator, v2Research, v2Evaluator, v2Data, v2StratOps, v2Portfolio, v2Risk, v2Trading] = await Promise.all([
    'operator', 'research-agent', 'independent-evaluator', 'data-agent',
    'strategy-operations-agent', 'portfolio-agent', 'risk-reviewer', 'trading-operations-agent',
  ].map(name => v2Env.client(name)));

  // Populate isolated V1 stack with all merged studies PLUS a planned Study, an accepted HoldoutClaim,
  // AND a ClaimUntouchedHoldout -> WithdrawHoldoutClaim pair leaving an empty MarketMonth (F-04).
  await importStudies(v1Operator);
  await v1Operator.apply('RegisterStudy', {
    id: 'p4-rehearsal-planned',
    title: 'P4 Rehearsal Planned Holdout Study',
    question: 'Does the migrated planned study preserve its accepted holdout claim?',
    boundary: 'canonical_campaign',
    state: 'planned',
  });
  await v1Operator.apply('ClaimUntouchedHoldout', {
    id: 'p4-rehearsal-dec-claim',
    title: 'December 2026 Untouched Holdout',
    study: { type: 'Study', id: 'p4-rehearsal-planned' },
    market: { type: 'Market', id: 'binance-usdm' },
    firstDay: '2026-12-01',
    lastDay: '2026-12-05',
    statement: 'Reserved untouched holdout window for migration rehearsal.',
  });
  await v1Operator.apply('ClaimUntouchedHoldout', {
    id: 'p5-withdrawn-jan-claim',
    title: 'January 2027 Withdrawn Holdout',
    study: { type: 'Study', id: 'p4-rehearsal-planned' },
    market: { type: 'Market', id: 'binance-usdm' },
    firstDay: '2027-01-01',
    lastDay: '2027-01-03',
    statement: 'Withdrawn holdout claim leaving an empty MarketMonth record in V1.',
  });
  await v1Operator.apply('WithdrawHoldoutClaim', {
    claim: { type: 'HoldoutClaim', id: 'p5-withdrawn-jan-claim' },
  });
}, { timeout: 420_000 });

after(() => {
  v1Env.reset({ quiet: true });
  v2Env.reset({ quiet: true });
  rmSync(backups, { recursive: true, force: true });
});

test('pre-migration proven V1 backup + cryptographic export + deterministic dry-run plan', { timeout: 180_000 }, async () => {
  preCutoverBackup = await v1Env.backup();
  assert.equal(preCutoverBackup.proven, true);
  assert.ok(preCutoverBackup.objects > 0);

  v1Snapshot = await exportV1Ledger(v1Operator, {
    sourceProject: v1Env.project,
    backup: preCutoverBackup,
  });
  assert.equal(verifyV1ExportIntegrity(v1Snapshot).ok, true);
  assert.equal(v1Snapshot.counts.Market, expectedMarketCount);
  assert.equal(v1Snapshot.counts.Study, expectedStudyCount);
  assert.equal(v1Snapshot.counts.HoldoutClaim, expectedHoldoutClaimCount);
  const emptyJanMonth = v1Snapshot.objects.MarketMonth.find(m => m.id === 'binance-usdm:2027-01');
  assert.ok(emptyJanMonth, 'V1 export includes the empty MarketMonth left by WithdrawHoldoutClaim');
  assert.deepEqual(emptyJanMonth.properties.exposedDays, []);
  assert.deepEqual(emptyJanMonth.properties.reservedDays, []);
  assert.ok(v1Snapshot.counts.Evidence >= 7);
  assert.ok(v1Snapshot.counts.Finding >= 6);

  migrationPlan = planV1ToV2Migration(v1Snapshot);
  assert.equal(migrationPlan.v2Counts.Study, expectedStudyCount);
  assert.equal(migrationPlan.v2Counts.Evidence, v1Snapshot.counts.Evidence);
  assert.equal(migrationPlan.v2Counts.Finding, v1Snapshot.counts.Finding);
  const emptyMonthSplit = migrationPlan.ops.find(op => op.objectType === 'ValidationSplit' && op.objectId === 'v1:month-holdout:binance-usdm:2027-01');
  assert.ok(emptyMonthSplit, 'F-04: empty MarketMonth planned losslessly as ValidationSplit');
  const emptyRule = JSON.parse(emptyMonthSplit.properties.rule);
  assert.deepEqual(emptyRule.exposedDays, []);
  assert.deepEqual(emptyRule.reservedDays, []);
  assert.deepEqual(emptyRule.linkedClaims, ['p5-withdrawn-jan-claim']);

  // Dry-run against fresh V2 reports all objects to create and writes nothing.
  const dryRun = await applyV1Migration(v2Operator, migrationPlan, { dryRun: true });
  assert.equal(dryRun.mode, 'dry-run');
  assert.equal(dryRun.toCreateCount, migrationPlan.totalObjects);
  assert.equal(dryRun.conflictCount, 0);
  assert.equal((await v2Operator.query({ type: 'Study', limit: 100 })).items.length, 0);

  // Non-operator Agents are strictly forbidden from calling MigrateV1LedgerObject.
  await assert.rejects(
    v2Research.apply('MigrateV1LedgerObject', {
      objectType: 'Dataset',
      objectId: 'v1:market:unauthorized',
      properties: { datasetId: 'v1:market:unauthorized', title: 'Forbidden' },
    }),
    err => err.status === 403,
    'research-agent cannot invoke operator-only V1 migration action',
  );
});

test('apply V1 -> V2 migration, verify 100% count/hash/link/state-log/marking parity, and prove idempotent rerun', { timeout: 180_000 }, async () => {
  const firstApply = await applyV1Migration(v2Operator, migrationPlan);
  assert.equal(firstApply.created, migrationPlan.totalObjects);
  assert.equal(firstApply.unchanged, 0);
  assert.equal(firstApply.linksAdded, migrationPlan.totalLinks);

  const verification = await verifyV1ToV2Migration(v2Operator, v1Snapshot, migrationPlan, {
    researchClient: v2Research,
    evaluatorClient: v2Evaluator,
  });
  assert.equal(verification.ok, true, `Verification issues: ${verification.issues.join('; ')}`);
  assert.equal(verification.evidenceHashesVerified, v1Snapshot.counts.Evidence);
  assert.equal(verification.datasetHashesVerified, v1Snapshot.counts.Dataset);
  assert.equal(verification.markingsVerified, v1Snapshot.counts.Finding);
  assert.equal(verification.linksVerified, migrationPlan.totalLinks);
  assert.equal(verification.stateLogsVerified, expectedStudyCount);
  assert.equal(verification.markingIsolationVerified, true);
  assert.equal(verification.studyStateLogCount, expectedStudyCount);

  // Verify specific mapped lifecycle states in V2 Study & StudyStateLog.
  const studyMap = new Map((await v2Operator.query({ type: 'Study', limit: 100 })).items.map(s => [s.ref.id, s.properties.state]));
  assert.equal(studyMap.get('oi-fast-trend'), 'Stopped');
  assert.equal(studyMap.get('oi-vol-sequence'), 'Concluded');
  assert.equal(studyMap.get('r28-item212-nonsealed-factor-factory'), 'Concluded');
  assert.equal(studyMap.get('p4-rehearsal-planned'), 'Planning');

  // Verify V2 migrated day-level exposure coverage for bybit-linear (warmup 2026-06-01..07, July 31 context, August 1..30) and market isolation.
  const v2ExposureItems = [];
  for (let cursor; ;) {
    const page = await v2Operator.query({ type: 'DataExposureRecord', limit: 100, cursor });
    v2ExposureItems.push(...page.items);
    if (!(cursor = page.cursor)) break;
  }
  const v2Exposures = new Map(v2ExposureItems.map(item => [item.ref.id, item]));
  assert.equal(v2Exposures.size, migrationPlan.v2Counts.DataExposureRecord);
  const v2BybitWarmup = v2Exposures.get('r28-item212-warmup');
  assert.ok(v2BybitWarmup, 'V2 preserves r28-item212-warmup exposure');
  assert.equal(v2BybitWarmup.properties.rangeFrom, '2026-06-01T00:00:00.000Z');
  assert.equal(v2BybitWarmup.properties.rangeTo, '2026-06-07T23:59:59.999Z');
  const v2BybitJul31Context = v2Exposures.get('r28-item212-inner-dev-context');
  assert.ok(v2BybitJul31Context, 'V2 preserves r28-item212-inner-dev-context exposure');
  assert.equal(v2BybitJul31Context.properties.rangeFrom, '2026-07-31T00:00:00.000Z');
  assert.equal(v2BybitJul31Context.properties.rangeTo, '2026-07-31T23:59:59.999Z');
  const v2BybitJun = v2Exposures.get('v1:month-exposure:bybit-linear:2026-06');
  assert.ok(v2BybitJun, 'V2 preserves bybit-linear June MarketMonth exposure');
  assert.deepEqual(JSON.parse(v2BybitJun.properties.purpose).exposedDays.slice(0, 7), [1, 2, 3, 4, 5, 6, 7]);
  const v2BybitJul = v2Exposures.get('v1:month-exposure:bybit-linear:2026-07');
  assert.ok(v2BybitJul, 'V2 preserves bybit-linear July MarketMonth exposure');
  assert.ok(JSON.parse(v2BybitJul.properties.purpose).exposedDays.includes(31));
  const v2BybitAug = v2Exposures.get('v1:month-exposure:bybit-linear:2026-08');
  assert.ok(v2BybitAug, 'V2 preserves bybit-linear August MarketMonth exposure');
  assert.equal(JSON.parse(v2BybitAug.properties.purpose).exposedDays.includes(31), false);
  assert.equal(v2Exposures.get('v1:month-exposure:binance-usdm:2026-06'), undefined);
  assert.equal(v2Exposures.get('v1:month-exposure:bybit-linear:2026-11'), undefined);

  // Re-running migration a SECOND time is 100% idempotent: zero new creates, zero new links, zero new StudyStateLog rows!
  const diffBeforeSecond = await diffMigrationPlan(v2Operator, migrationPlan);
  assert.equal(diffBeforeSecond.toCreateCount, 0);
  assert.equal(diffBeforeSecond.linksToCreateCount, 0);
  assert.equal(diffBeforeSecond.conflictCount, 0);

  const secondApply = await applyV1Migration(v2Operator, migrationPlan);
  assert.equal(secondApply.created, 0);
  assert.equal(secondApply.unchanged, migrationPlan.totalObjects);
  assert.equal(secondApply.linksAdded, 0);

  const verifyAfterSecond = await verifyV1ToV2Migration(v2Operator, v1Snapshot, migrationPlan, {
    researchClient: v2Research,
    evaluatorClient: v2Evaluator,
  });
  assert.equal(verifyAfterSecond.ok, true);
  assert.equal(verifyAfterSecond.studyStateLogCount, expectedStudyCount, 'idempotent rerun creates zero duplicate StudyStateLog entries');

  // F-06b: Runbook Step D -> E (migrate:v1 apply + sync:domains -> migrate:v1 verify --check-isolation) MUST pass!
  const T1 = '2026-12-07T02:00:00.000Z';
  const runnerMap = {
    Data: v2Data,
    Research: v2Evaluator,
    Strategy: v2StratOps,
    Portfolio: v2Portfolio,
    Risk: v2Risk,
    Trading: v2Trading,
  };
  const syncRes = await collectAndSyncDomains({
    env: v2Env,
    domains: DOMAIN_SOURCE_DOMAINS,
    fixture: makeCompleteDomainsFixture(T1),
    at: T1,
    operatorClient: v2Operator,
    runnerForDomain: domain => runnerMap[domain],
  });
  assert.equal(syncRes.mode, 'collect-and-sync');
  assert.ok(syncRes.recorded.every(r => r.complete === true));

  const verifyAfterDomains = await verifyV1ToV2Migration(v2Operator, v1Snapshot, migrationPlan, {
    researchClient: v2Research,
    evaluatorClient: v2Evaluator,
  });
  assert.equal(verifyAfterDomains.ok, true, `Step D->E verify failed: ${verifyAfterDomains.issues.join('; ')}`);
  assert.equal(verifyAfterDomains.markingIsolationVerified, true);
  assert.ok(verifyAfterDomains.totalV2ObjectCounts.Finding > verifyAfterDomains.objectCounts.Finding, 'coexisting domain findings present');
  assert.ok(verifyAfterDomains.totalV2ObjectCounts.BacktestReport > verifyAfterDomains.objectCounts.BacktestReport, 'coexisting domain reports present');
});

test('verified rollback rehearsal restores isolated V1 stack via --backup-file and reverts post-backup mutations cleanly', { timeout: 420_000 }, async () => {
  // F-06a: Mutate V1 AFTER preCutoverBackup, then run rehearseBackupRollback with backupFile + expectedSnapshot!
  await v1Operator.apply('RegisterStudy', {
    id: 'post-cutover-residue-study',
    title: 'Post-cutover study that rollback must erase',
    question: 'Should disappear after restore',
    boundary: 'out_of_boundary_diagnostic',
    state: 'planned',
  });
  assert.equal((await v1Operator.query({ type: 'Study', limit: 100 })).items.length, expectedStudyCount + 1);

  const rollbackWithExpected = await rehearseBackupRollback(v1Env, {
    backupFile: preCutoverBackup.file,
    expectedSnapshot: v1Snapshot,
    quiet: true,
  });
  assert.equal(rollbackWithExpected.ok, true);
  assert.equal(rollbackWithExpected.verifiedAgainst, 'expected-export');
  assert.ok(rollbackWithExpected.replacedBackup, 'restore backs up the replaced ledger before rolling back');
  assert.equal(rollbackWithExpected.manifestDigest, v1Snapshot.manifestDigest, 'exact pre-cutover manifestDigest restored');
  assert.deepEqual(rollbackWithExpected.counts, v1Snapshot.counts, 'exact pre-cutover object counts restored');

  const v1AfterRestore = await v1Env.client('operator');
  assert.equal((await v1AfterRestore.object('Study', 'post-cutover-residue-study')), undefined, 'zero residue after rollback');

  // F-06a (metadata path): Mutate V1 again and rollback with backupFile ONLY (no expectedSnapshot) -> verifies against backup metadata!
  await v1AfterRestore.apply('RegisterStudy', {
    id: 'post-cutover-residue-study-2',
    title: 'Second post-cutover mutation',
    question: 'Should disappear via backup-file metadata verification too',
    boundary: 'out_of_boundary_diagnostic',
    state: 'planned',
  });
  const rollbackWithMeta = await rehearseBackupRollback(v1Env, {
    backupFile: preCutoverBackup.file,
    quiet: true,
  });
  assert.equal(rollbackWithMeta.ok, true);
  assert.equal(rollbackWithMeta.verifiedAgainst, 'backup-metadata');
  assert.equal(rollbackWithMeta.manifestDigest, v1Snapshot.manifestDigest);
  const v1AfterSecondRestore = await v1Env.client('operator');
  assert.equal((await v1AfterSecondRestore.object('Study', 'post-cutover-residue-study-2')), undefined, 'zero residue after second rollback');
});
