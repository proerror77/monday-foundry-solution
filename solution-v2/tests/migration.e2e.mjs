// V2 P4 end-to-end: full V1 -> V2 lossless ledger migration, cryptographic parity verification,
// idempotent re-execution, marking isolation, and verified backup/restore rollback rehearsal.
// Uses two isolated throwaway Compose stacks (ports 3394 & 3393) and cleans them up completely;
// NEVER touches monday-foundry-local (3310) or monday-foundry-v2 (3312).
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { environment } from '../../scripts/environment.mjs';
import { importStudies } from '../../scripts/import-studies.mjs';
import {
  applyV1Migration, diffMigrationPlan, exportV1Ledger, planV1ToV2Migration,
  rehearseBackupRollback, verifyV1ExportIntegrity, verifyV1ToV2Migration,
} from '../migrations/v1.mjs';

const backups = mkdtempSync(join(tmpdir(), 'monday-v2-p4-mig-backups-'));
const v1Env = environment('monday-foundry-v1-p4-mig-e2e', 3394, { backups });
const v2Env = environment('monday-foundry-v2-p4-mig-e2e', 3393, { backups });

let v1Operator, v2Operator, v2Research, v2Evaluator;
let preCutoverBackup;
let v1Snapshot;
let migrationPlan;

before(async () => {
  v1Env.reset({ quiet: true });
  v2Env.reset({ quiet: true });
  await Promise.all([
    v1Env.up({ quiet: true, solution: 'solution' }),
    v2Env.up({ quiet: true, solution: 'solution-v2/package' }),
  ]);
  v1Operator = await v1Env.client('operator');
  [v2Operator, v2Research, v2Evaluator] = await Promise.all([
    'operator', 'research-agent', 'independent-evaluator',
  ].map(name => v2Env.client(name)));

  // Populate isolated V1 stack with all merged studies PLUS a planned Study & accepted HoldoutClaim
  // so every V1 state (planned, reported, superseded, accepted, disputed) and MarketMonth field is exercised.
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
  assert.equal(v1Snapshot.counts.Study, 3);
  assert.equal(v1Snapshot.counts.HoldoutClaim, 2);
  assert.ok(v1Snapshot.counts.Evidence >= 7);
  assert.ok(v1Snapshot.counts.Finding >= 6);

  migrationPlan = planV1ToV2Migration(v1Snapshot);
  assert.equal(migrationPlan.v2Counts.Study, 3);
  assert.equal(migrationPlan.v2Counts.Evidence, v1Snapshot.counts.Evidence);
  assert.equal(migrationPlan.v2Counts.Finding, v1Snapshot.counts.Finding);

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
  assert.equal(verification.stateLogsVerified, 3);
  assert.equal(verification.markingIsolationVerified, true);
  assert.equal(verification.studyStateLogCount, 3);

  // Verify specific mapped lifecycle states in V2 Study & StudyStateLog.
  const studyMap = new Map((await v2Operator.query({ type: 'Study', limit: 100 })).items.map(s => [s.ref.id, s.properties.state]));
  assert.equal(studyMap.get('oi-fast-trend'), 'Stopped');
  assert.equal(studyMap.get('oi-vol-sequence'), 'Concluded');
  assert.equal(studyMap.get('p4-rehearsal-planned'), 'Planning');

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
  assert.equal(verifyAfterSecond.studyStateLogCount, 3, 'idempotent rerun creates zero duplicate StudyStateLog entries');
});

test('verified rollback rehearsal restores isolated V1 stack to exact pre-cutover state with zero residue', { timeout: 180_000 }, async () => {
  // Simulate a post-cutover write on isolated V1, then restore pre-cutover backup and prove zero residue!
  await v1Operator.apply('RegisterStudy', {
    id: 'post-cutover-residue-study',
    title: 'Post-cutover study that rollback must erase',
    question: 'Should disappear after restore',
    boundary: 'out_of_boundary_diagnostic',
    state: 'planned',
  });
  assert.equal((await v1Operator.query({ type: 'Study', limit: 100 })).items.length, 4);

  const restored = await v1Env.restore(preCutoverBackup.file, { quiet: true });
  assert.ok(restored.replaced, 'restore backs up the replaced ledger before rolling back');

  const v1AfterRestore = await v1Env.client('operator');
  const afterSnapshot = await exportV1Ledger(v1AfterRestore, { sourceProject: v1Env.project });
  assert.equal(afterSnapshot.manifestDigest, v1Snapshot.manifestDigest, 'exact pre-cutover manifestDigest restored');
  assert.deepEqual(afterSnapshot.counts, v1Snapshot.counts, 'exact pre-cutover object counts restored');
  assert.equal((await v1AfterRestore.object('Study', 'post-cutover-residue-study')), undefined, 'zero residue after rollback');

  // Also verify the one-step rehearseBackupRollback helper cleanly proves backup + restore parity.
  const rehearsal = await rehearseBackupRollback(v1Env, { quiet: true });
  assert.equal(rehearsal.ok, true);
  assert.equal(rehearsal.manifestDigest, v1Snapshot.manifestDigest);
});
