import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  buildNextStepResearchQueueFromV3, loadAndVerifyFrozenP3Rules, publishP3ProofAfterTeardown, runRealP3FactorFactoryDockerProof, verifyP3SummaryPair,
} from '../research-pipeline/v3-rsi/p3-r28-factor-factory-driver.mjs';

const rules = loadAndVerifyFrozenP3Rules();
const { datasetContract: ds, splitSpec: split } = rules;
const codePath = 'research-pipeline/v3-rsi/run_p3_r28_factor_factory.py';
const sha = execFileSync('git', ['rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
const hash = createHash('sha256').update(execFileSync('git', ['show', `${sha}:${codePath}`])).digest('hex');

// In-memory contract fixtures only. They never reach the installer or write proof files.
function summary(tight) {
  const name = tight ? 'tight' : 'primary';
  const prior = tight ? 34 : 32;
  const count = tight ? 1 : 2;
  const total = prior + count;
  const evaluated = Array.from({ length: count }, (_, i) => ({
    factorVersionId: `gov:factor-version:test${i}:1.0.0-${name}`, candidateId: `c${i}`, factorId: `f${i}`,
    canonicalDefinitionDigest: 'a'.repeat(64), immutabilityDigest: 'b'.repeat(64),
    innerDevEvaluated: true, outcome: 'falsified_retained', cumulativeTrialsDenominator: total,
  }));
  return {
    schema: 'monday.v3.p3_r28_factor_factory_run_output.v1',
    studyId: 'gov:study:test', factoryRunId: `gov:factor-factory-run:${name}`,
    trainSplitId: 'gov:split:p3-r28-item212-train-2026-06-08',
    innerDevSplitId: 'gov:split:p3-r28-item212-inner-dev-2026-08-01',
    datasetFamily: ds.datasetFamily, factorFamily: ds.factorFamily,
    frozenRulesDigest: rules.frozenRulesDigest, frozenRulesVersion: rules.rulesVersion,
    inputShard: {
      allowSyntheticTestShard: false, gcsNpzUri: ds.authorizedShardGcsUri,
      npzSha256: ds.authorizedShardSha256, npzByteSize: ds.authorizedShardByteSize,
      window: { nhour: ds.nhour, availableAtExceedingCutoffCount: 0,
        startUtc: split.warmup.openUtc[0], startAvailableAtUtc: split.warmup.availableAtUtc[0],
        endUtc: ds.maxOpenUtc, endAvailableAtUtc: ds.maxAvailableAtUtc },
    },
    timeSplit: {
      trainSplitRangeUtc: ['2026-06-08T00:00:00Z', '2026-07-31T00:00:00Z'],
      innerDevSplitRangeUtc: ['2026-08-01T00:00:00Z', '2026-08-31T00:00:00Z'],
      trainDecisionAvailableAtWindowUtc: [...split.train.decisionAvailableAtUtc],
      innerDevDecisionAvailableAtWindowUtc: [...split.innerDev.decisionAvailableAtUtc],
      maxLabelAvailableAtUtc: ds.maxAvailableAtUtc, purgeGapHours: 24,
    },
    codeProvenance: {
      codeProvenanceStatus: 'verified', codeRepo: 'proerror77/monday-foundry-solution',
      codePath, trackedRepoRelativePath: codePath, codeCommitSha: sha, gitHeadSha: sha,
      gitDirty: false, sourceDirty: false, codeDigest: hash, verifiedCommitBlobSha256: hash,
    },
    startedAtUtc: tight ? '2026-12-27T00:10:00Z' : '2026-12-27T00:00:00Z',
    completedAtUtc: tight ? '2026-12-27T00:10:01Z' : '2026-12-27T00:00:01Z',
    stopReason: tight ? 'budget_exhausted' : 'completed_queue',
    budget: { ...rules.resourceAndSearchBudgets, maxInnerDevEvaluations: tight ? 1 : 8,
      consumedCpuSeconds: 0.5, consumedWallSeconds: 1 },
    funnelCounts: { generatedCount: 2, innerDevEvaluatedCount: count, budgetSkippedCount: 2 - count },
    multipleTestingLedger: { priorCumulativeTrials: prior, newEvaluatedTrials: count,
      cumulativeTrialsDenominator: total, failedEvaluationsIncludedInDenominator: true },
    compactCandidateLedger: tight ? [...evaluated, { outcome: 'skipped_budget_exhausted' }] : evaluated,
    evaluatedCandidatesDetail: evaluated.map((row) => ({ ...row, multipleTesting: { cumulativeTrialsDenominator: total } })),
  };
}

test('P3 requires the measured tight run before any Docker work', async () => {
  await assert.rejects(runRealP3FactorFactoryDockerProof({}), /Missing required tight summary/);
  const primary = summary(false);
  const tight = summary(true);
  assert.deepEqual(verifyP3SummaryPair(primary, tight), rules);
  assert.throws(() => verifyP3SummaryPair(tight, primary));
  assert.throws(() => verifyP3SummaryPair(primary, primary));
});

test('P3 rejects stale identities, altered budgets, false stop reasons and denominator resets', () => {
  for (const mutate of [
    (r) => { r.studyId += '-other'; },
    (r) => { r.innerDevSplitId += '-other'; },
    (r) => { r.inputShard.npzSha256 = 'c'.repeat(64); },
    (r) => { r.timeSplit.purgeGapHours = 0; },
    (r) => { r.codeProvenance.codeCommitSha = 'd'.repeat(40); },
    (r) => { r.frozenRulesDigest = 'e'.repeat(64); },
    (r) => { r.budget.maxInnerDevEvaluations = 8; },
    (r) => { r.budget.consumedWallSeconds = 181; },
    (r) => { r.stopReason = 'completed_queue'; },
    (r) => { r.multipleTestingLedger.priorCumulativeTrials--; },
    (r) => { r.multipleTestingLedger.newEvaluatedTrials++; },
    (r) => { r.multipleTestingLedger.cumulativeTrialsDenominator++; },
    (r) => { r.compactCandidateLedger[0].cumulativeTrialsDenominator--; },
    (r) => { r.evaluatedCandidatesDetail[0].immutabilityDigest = 'f'.repeat(64); },
  ]) {
    const tight = summary(true);
    mutate(tight);
    assert.throws(() => verifyP3SummaryPair(summary(false), tight), String(mutate));
  }
  const pair = [summary(false), summary(true)];
  for (const run of pair) {
    run.codeProvenance.codeDigest = run.codeProvenance.verifiedCommitBlobSha256 = '0'.repeat(64);
  }
  assert.throws(() => verifyP3SummaryPair(...pair));
});

test('P3 publishes a completed proof only after teardown succeeds', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'p3-proof-test-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const output = join(dir, 'proof.json');
  const proof = { isolatedDockerMondayV3Readback: { teardownCompleted: false } };
  const collect = async () => proof;
  await assert.rejects(publishP3ProofAfterTeardown(collect, async () => {
    assert.equal(existsSync(output), false);
    throw new Error('cleanup failed');
  }, output), /cleanup failed/);
  assert.equal(existsSync(output), false);
  assert.equal(proof.isolatedDockerMondayV3Readback.teardownCompleted, false);

  let cleaned = false;
  await assert.rejects(publishP3ProofAfterTeardown(async () => {
    throw new Error('readback failed');
  }, () => { cleaned = true; }, output), /readback failed/);
  assert.equal(cleaned, true);
  assert.equal(existsSync(output), false);

  await publishP3ProofAfterTeardown(collect, () => {
    assert.equal(existsSync(output), false);
  }, output);
  assert.equal(JSON.parse(readFileSync(output)).isolatedDockerMondayV3Readback.teardownCompleted, true);
});

test('P3 next-step reads run sequentially and reject an unverified factory boundary', async () => {
  const asOf = '2026-12-26T12:00:00.000Z';
  const datasetFamily = 'test-dataset';
  const factorFamily = 'test-factor';
  const paradigm = 'trend_alpha';
  const calls = [];
  let active = 0;
  let peak = 0;
  const client = {
    async call(name, args) {
      calls.push([name, args]);
      peak = Math.max(peak, ++active);
      await new Promise((resolve) => setImmediate(resolve));
      active--;
      return { schema: 'monday.v3.factor_factory_status.v1', boundaryProtectionVerified: false };
    },
  };
  await assert.rejects(
    buildNextStepResearchQueueFromV3({ client, asOf, datasetFamily, factorFamily, paradigm }),
    /lacks verified ProtectedWindowBoundary attestation/,
  );
  assert.deepEqual(calls, [
    ['QueryFactorFactoryStatus', { asOf, datasetFamily, factorFamily }],
    ['QueryFactorAssets', { asOf, datasetFamily, family: factorFamily }],
    ['QueryResearchKnowledgeNetwork', {
      asOf, paradigm, datasetFamily,
      queryText: 'r28 factor factory pre_all_costs incremental value multiple testing',
    }],
    ['RecommendNextResearchAxis', { asOf, paradigm, datasetFamily }],
  ]);
  assert.equal(peak, 1);
});
